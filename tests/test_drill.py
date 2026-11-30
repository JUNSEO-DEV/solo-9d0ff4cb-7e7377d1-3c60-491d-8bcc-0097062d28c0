"""End-to-end tests for the reconciliation delivery drill.

These exercise the real Flask app plus the in-process producer/sidecar workers,
so they cover the same code paths compose runs (the only difference is the
transport: HTTP versus a direct store client).

The requirements under test:

1. success is shown and download opened only when the *same* run has a
   successful main exit AND a complete upload;
2. a successful main container whose upload failed can re-upload the original;
3. a failed main container may be rerun immediately; the failed round's file is
   never published, and late upload results cannot change the new round's
   state or file;
4. ordering - sidecar finishing first still works;
5. retry and rerun interleaved with late/stale upload results.
"""
from __future__ import annotations

import hashlib
import time
from pathlib import Path

import pytest

from app import create_app
from app.state import RunStore, UploadJob, sha256_file


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------
@pytest.fixture()
def make_app(tmp_path):
    apps = []

    def factory(*, scheduler=True):
        app = create_app(
            data_root=tmp_path / "data",
            worker_token="test-worker",
            start_scheduler=scheduler,
        )
        apps.append(app)
        return app

    yield factory
    for app in apps:
        app.extensions["orchestrator"].shutdown()


@pytest.fixture()
def store(tmp_path):
    return RunStore(tmp_path / "store")


def wait_for(client, run_id, predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = client.get(f"/api/runs/{run_id}").get_json()
        if predicate(last):
            return last
        time.sleep(0.02)
    raise AssertionError(f"timed out; last state: {last}")


def phase_is(phase):
    return lambda run: run["phase"] == phase


def body_matches(published_sha, produced_sha):
    return published_sha == produced_sha


# ---------------------------------------------------------------------------
# Shipped worker happy paths
# ---------------------------------------------------------------------------
def test_main_first_publishes_and_serves_verified_download(make_app):
    app = make_app()
    client = app.test_client()
    created = client.post(
        "/api/runs", json={"order": "main_first", "lines": 40, "filename": "recon.csv"}
    ).get_json()

    final = wait_for(client, created["run_id"], phase_is("published"))
    assert final["downloadable"] is True
    assert final["main_exit_code"] == 0
    assert final["published_sha256"] == final["produced_sha256"]

    resp = client.get(final["download_url"])
    assert resp.status_code == 200
    assert resp.headers["Content-Type"].startswith("text/csv")
    assert hashlib.sha256(resp.data).hexdigest() == final["published_sha256"]
    # 1 header + 40 rows
    assert resp.data.count(b"\n") == 41


def test_sidecar_finishes_first_then_publishes_on_main_exit(make_app):
    app = make_app()
    client = app.test_client()
    created = client.post(
        "/api/runs",
        json={"order": "sidecar_first", "lines": 25, "main_delay": 1.2},
    ).get_json()

    # Upload must complete while the main container is still running.
    mid = wait_for(
        client,
        created["run_id"],
        lambda r: r["phase"] == "awaiting_main" and r["uploaded"],
    )
    assert mid["downloadable"] is False  # not delivered until main exits 0
    assert mid["main_exit_code"] is None

    final = wait_for(client, created["run_id"], phase_is("published"))
    assert final["downloadable"] is True
    assert final["published_sha256"] == final["produced_sha256"]
    assert client.get(final["download_url"]).status_code == 200


def test_upload_failure_then_retry_original_file(make_app):
    app = make_app()
    client = app.test_client()
    created = client.post(
        "/api/runs", json={"order": "main_first", "lines": 30, "upload_fail_once": True}
    ).get_json()

    failed = wait_for(client, created["run_id"], phase_is("retrying"))
    assert failed["can_retry_upload"] is True
    assert failed["downloadable"] is False
    assert failed["download_url"] is None
    assert failed["main_exit_code"] == 0
    produced_sha = failed["produced_sha256"]

    retry = client.post(f"/api/runs/{created['run_id']}/retry-upload")
    assert retry.status_code == 200

    final = wait_for(client, created["run_id"], phase_is("published"))
    # The retry ships the *same* original file, not a regenerated one.
    assert final["published_sha256"] == produced_sha
    assert final["attempt"] == 1
    assert final["upload_attempts"] == 2
    assert client.get(final["download_url"]).status_code == 200


def test_failed_main_never_publishes_and_rerun_starts_new_attempt(make_app):
    app = make_app()
    client = app.test_client()
    created = client.post(
        "/api/runs", json={"order": "main_first", "lines": 20, "main_exit_code": 1}
    ).get_json()
    run_id = created["run_id"]

    failed = wait_for(client, run_id, phase_is("main_failed"))
    assert failed["can_rerun"] is True
    assert failed["downloadable"] is False
    assert failed["published_sha256"] is None

    rerun = client.post(f"/api/runs/{run_id}/rerun", json={"plan": {"main_exit_code": 0}})
    assert rerun.status_code == 200 and rerun.get_json()["attempt"] == 2

    final = wait_for(client, run_id, phase_is("published"))
    assert final["attempt"] == 2
    assert final["history"] and final["history"][0]["attempt"] == 1
    assert final["history"][0]["main_exit_code"] == 1
    assert client.get(final["download_url"]).status_code == 200


def test_download_token_is_not_guessable_and_revoked_before_publish(make_app):
    app = make_app()
    client = app.test_client()
    created = client.post(
        "/api/runs", json={"order": "main_first", "lines": 5, "upload_fail_once": True}
    ).get_json()
    run_id = created["run_id"]
    wait_for(client, run_id, phase_is("retrying"))

    # No download exists while upload has not succeeded.
    assert client.get(f"/runs/{run_id}/download/deadbeef").status_code == 404
    assert client.get(f"/runs/{run_id}/download/").status_code == 404


# ---------------------------------------------------------------------------
# Stale / late result isolation (unit level, deterministic)
# ---------------------------------------------------------------------------
def _make_run(store, *, lines=10, plan=None):
    run = store.create_run(filename="recon.csv", lines=lines, plan=plan or {"order": "sidecar_first"})
    return run


def _produce(store, run, *, exit_code=None):
    from app.sample import render_reconciliation

    data = render_reconciliation(run_id=run.run_id, attempt=run.attempt, lines=run.lines)
    path = store.producer_path(run)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    digest = hashlib.sha256(data).hexdigest()
    reg = store.register_produced(
        run.run_id, attempt_token=run.attempt_token, sha256=digest, size=len(data)
    )
    assert reg["accepted"], reg
    if exit_code is not None:
        store.main_exit(run.run_id, exit_code, attempt_token=run.attempt_token)
    return digest, len(data)


def _stage(store, job, data):
    from pathlib import Path

    path = Path(job.staging_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)


def test_late_upload_after_main_failure_does_not_publish(store):
    run = _make_run(store)
    data_digest, _ = _produce(store, run)
    job = store.claim_sidecar()
    assert job is not None
    _stage(store, job, store.producer_path(run).read_bytes())

    # Main container fails while the upload is in flight.
    store.main_exit(run.run_id, 1, attempt_token=run.attempt_token)
    assert run.phase.value == "main_failed"
    assert run.downloadable is False

    result = store.complete_upload(job, success=True)
    assert result["accepted"] is False
    assert run.phase.value == "main_failed"
    assert run.downloadable is False
    assert run.published_path is None


def test_late_upload_from_old_attempt_cannot_touch_rerun(store):
    run = _make_run(store, plan={"order": "sidecar_first"})
    old_digest, _ = _produce(store, run, exit_code=1)
    old_token = run.attempt_token
    old_attempt = run.attempt
    assert run.phase.value == "main_failed"

    store.rerun(run.run_id)
    assert run.attempt == 2 and run.attempt_token != old_token

    # An upload job bound to the discarded attempt arrives late.
    stale = UploadJob(
        run_id=run.run_id,
        attempt=old_attempt,
        attempt_token=old_token,
        upload_token="whatever",
        source_path=str(store.producer_path(run)),
        staging_path=str(store.staging_path(run)),
        expected_sha256="0" * 64,
        expected_bytes=1,
    )
    before = run.phase.value
    result = store.complete_upload(stale, success=True)
    assert result["accepted"] is False
    assert "stale attempt" in result["reason"]
    assert run.phase.value == before
    assert run.published_path is None

    # The new attempt still publishes cleanly afterwards.
    new_digest, _ = _produce(store, run, exit_code=0)
    job = store.claim_sidecar()
    _stage(store, job, store.producer_path(run).read_bytes())
    out = store.complete_upload(job, success=True)
    assert out["accepted"] is True and run.downloadable is True
    assert run.published_sha256 == new_digest != old_digest

    # A *replayed* attempt-1 result arriving after attempt 2 published must
    # still be reported as stale, not re-published.
    replay = store.complete_upload(stale, success=True)
    assert replay["accepted"] is False and replay["reason"] == "stale attempt"
    assert run.published_sha256 == new_digest
    assert store.download_path(run.run_id, run.download_token) == Path(run.published_path)


def test_superseded_upload_token_is_ignored(store):
    run = _make_run(store)
    _produce(store, run)  # upload eligible, main still running
    job1 = store.claim_sidecar()
    assert job1 is not None
    # A second claim while the first is in flight hands out nothing.
    assert store.claim_sidecar() is None

    # Simulate the first worker dying: force the upload lease to expire. The
    # run records the failure and re-arms the upload; a healthy sidecar claims
    # it again, while the dead worker's late result is stale.
    import app.state as state_mod

    run.upload_token_at = time.monotonic() - state_mod.UPLOAD_LEASE_S - 1
    job2 = store.claim_sidecar()
    assert job2 is not None and job2.upload_token != job1.upload_token
    assert run.last_upload_error and "lease" in run.last_upload_error
    _stage(store, job2, store.producer_path(run).read_bytes())

    late = store.complete_upload(job1, success=True)
    assert late["accepted"] is False
    assert late["reason"] == "stale upload"

    fresh = store.complete_upload(job2, success=True)
    assert fresh["accepted"] is True


def test_upload_completion_before_exit_then_failure_discards_upload(store):
    """Out-of-order success followed by main failure must not leak a download."""
    run = _make_run(store)
    _produce(store, run)  # no exit yet
    job = store.claim_sidecar()
    _stage(store, job, store.producer_path(run).read_bytes())
    result = store.complete_upload(job, success=True)
    assert result["accepted"] is True
    assert run.phase.value == "awaiting_main"
    assert run.downloadable is False

    store.main_exit(run.run_id, 2, attempt_token=run.attempt_token)
    assert run.phase.value == "main_failed"
    assert run.downloadable is False
    assert run.published_path is None


def test_publish_is_atomic_and_checksum_matches(store):
    run = _make_run(store)
    digest, size = _produce(store, run)
    job = store.claim_sidecar()
    _stage(store, job, store.producer_path(run).read_bytes())
    store.complete_upload(job, success=True)
    store.main_exit(run.run_id, 0, attempt_token=run.attempt_token)
    assert run.downloadable is True
    published_digest, published_size = sha256_file(run.published_path)
    assert published_digest == digest and published_size == size
    # Published files live outside both the producer and staging directories.
    assert "/published/" in run.published_path


def test_tampered_staged_file_is_rejected(store):
    run = _make_run(store)
    _produce(store, run)
    job = store.claim_sidecar()
    _stage(store, job, b"tampered")  # wrong bytes
    result = store.complete_upload(job, success=True)
    assert result["accepted"] is True  # applied as a failure
    assert run.phase.value == "retrying"
    assert "checksum" in (run.last_upload_error or "")
    assert run.downloadable is False


def test_retry_rejected_after_publish_and_before_failure(store):
    run = _make_run(store)
    _produce(store, run)
    # Main still running: no upload-failed state yet, retry must be refused.
    assert store.retry_upload(run.run_id)["accepted"] is False

    job = store.claim_sidecar()
    _stage(store, job, store.producer_path(run).read_bytes())
    store.complete_upload(job, success=True)
    store.main_exit(run.run_id, 0, attempt_token=run.attempt_token)
    assert run.downloadable is True
    # Already published: no retry, no rerun.
    assert store.retry_upload(run.run_id)["accepted"] is False
    assert store.rerun(run.run_id)["accepted"] is False


def test_rerun_requires_main_failure(store):
    run = _make_run(store)
    _produce(store, run)
    # Main still running -> rerun refused.
    assert store.rerun(run.run_id)["accepted"] is False
    assert run.attempt == 1
    store.main_exit(run.run_id, 0, attempt_token=run.attempt_token)
    # Main succeeded, even before upload -> not a rerun candidate.
    assert store.rerun(run.run_id)["accepted"] is False


def test_failed_attempt_file_is_quarantined_not_reused(store):
    run = _make_run(store)
    old_digest, _ = _produce(store, run, exit_code=1)
    old_path = store.runs_dir / run.run_id / "attempt-1" / run.filename
    assert not old_path.exists()  # moved out of the live tree
    rejected = store.rejected_dir / run.run_id / "attempt-1" / run.filename
    assert rejected.exists() and sha256_file(rejected)[0] == old_digest

    store.rerun(run.run_id)
    new_digest, _ = _produce(store, run, exit_code=0)
    assert new_digest != old_digest
    persisted = (store.rejected_dir / run.run_id / "attempt-1" / run.filename)
    assert sha256_file(persisted)[0] == old_digest  # old bytes unchanged


# ---------------------------------------------------------------------------
# HTTP transport parity for the worker API
# ---------------------------------------------------------------------------
def test_worker_api_requires_token_and_round_trips(make_app, tmp_path):
    from app.sample import render_reconciliation
    from app.workers import ApiClient

    app = make_app(scheduler=False)
    with app.test_client() as client:
        created = client.post("/api/runs", json={"order": "sidecar_first"}).get_json()
    assert created["run_id"]

    import threading

    from werkzeug.serving import make_server

    server = make_server("127.0.0.1", 0, app, threaded=True)
    port = server.server_port
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        bad = ApiClient(f"http://127.0.0.1:{port}", token="wrong")
        assert bad.claim_main() is None  # 401 -> no job
        good = ApiClient(f"http://127.0.0.1:{port}", token="test-worker")
        job = good.claim_main()
        assert job is not None
        assert job["run_id"] == created["run_id"]

        store = app.extensions["store"]
        path = job["producer_path"]
        run = store.get(created["run_id"])
        data = render_reconciliation(run_id=run.run_id, attempt=run.attempt, lines=run.lines)
        import pathlib

        pathlib.Path(path).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(path).write_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        assert good.report_produced(run.run_id, job["attempt_token"], digest, len(data))[
            "accepted"
        ]
        assert good.report_exit(run.run_id, job["attempt_token"], 0)["accepted"]

        upload = good.claim_upload()
        assert upload is not None
        pathlib.Path(upload["staging_path"]).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(upload["staging_path"]).write_bytes(data)
        result = good.report_upload_result(upload, success=True)
        assert result["accepted"] and result["reason"] == "published"
        assert run.downloadable is True
    finally:
        server.shutdown()
        server.server_close()


# ---------------------------------------------------------------------------
# Concurrency: parallel claims and parallel uploads must not double-publish
# ---------------------------------------------------------------------------
def test_concurrent_upload_claims_single_winner(store):
    import threading

    run = _make_run(store)
    _produce(store, run)
    store.main_exit(run.run_id, 0, attempt_token=run.attempt_token)

    jobs, barrier = [], threading.Barrier(8)

    def claim():
        barrier.wait()
        jobs.append(store.claim_sidecar())

    threads = [threading.Thread(target=claim) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    winners = [j for j in jobs if j is not None]
    assert len(winners) == 1
    job = winners[0]
    _stage(store, job, store.producer_path(run).read_bytes())
    assert store.complete_upload(job, success=True)["accepted"] is True
    assert run.downloadable and run.upload_attempts == 1


def test_concurrent_reports_never_double_publish(store):
    import threading

    run = _make_run(store)
    _produce(store, run)
    store.main_exit(run.run_id, 0, attempt_token=run.attempt_token)
    job = store.claim_sidecar()
    _stage(store, job, store.producer_path(run).read_bytes())

    results, barrier = [], threading.Barrier(6)

    def report():
        barrier.wait()
        results.append(store.complete_upload(job, success=True))

    threads = [threading.Thread(target=report) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    accepted = [r for r in results if r["accepted"]]
    assert len(accepted) == 1  # exactly one result wins; the rest are stale
    assert run.downloadable
    published_once = [e for e in run.events if e.kind == "published"]
    assert len(published_once) == 1


def test_inflight_upload_when_main_fails_is_ignored(store):
    """sidecar_first: upload claimed, then main fails before it reports."""
    run = _make_run(store)  # sidecar_first plan
    _produce(store, run)
    job = store.claim_sidecar()
    assert job is not None
    _stage(store, job, store.producer_path(run).read_bytes())

    store.main_exit(run.run_id, 1, attempt_token=run.attempt_token)
    assert run.phase.value == "main_failed"
    result = store.complete_upload(job, success=True)
    assert result["accepted"] is False
    assert run.downloadable is False
    assert run.published_path is None


def test_worker_endpoints_reject_missing_token(make_app):
    app = make_app(scheduler=False)
    client = app.test_client()
    assert client.post("/api/jobs/claim-main").status_code == 401
    assert client.post("/api/jobs/claim-upload").status_code == 401
    created = client.post("/api/runs", json={"order": "main_first"}).get_json()
    assert (
        client.post(f"/api/jobs/{created['run_id']}/exit", json={"exit_code": 0}).status_code
        == 401
    )


# ---------------------------------------------------------------------------
# Per-side delivery timeouts
# ---------------------------------------------------------------------------
def _force_overdue(clock, seconds_ago=1.0):
    """Pretend the clock's deadline already passed (deterministic, no sleeping)."""
    now = time.time()
    clock.started_wall = now - clock.timeout_s - seconds_ago
    clock.deadline_wall = now - seconds_ago


def _produce_only(store, run):
    """Register the produced file without an exit (starts the sidecar clock)."""
    return _produce(store, run)


def test_timeout_clocks_start_on_dispatch_and_source_registration(store):
    run = store.create_run(
        filename="recon.csv",
        lines=5,
        plan={"order": "main_first", "main_timeout_s": 30, "sidecar_timeout_s": 12},
    )
    assert run.main_deadline.started is False
    assert run.sidecar_deadline.started is False

    job = store.claim_producer()
    assert job["run_id"] == run.run_id
    assert run.main_deadline.started is True
    # The sidecar clock starts only when the source file is registered.
    assert run.sidecar_deadline.started is False

    _produce(store, run)
    assert run.sidecar_deadline.started is True
    report = store.timeout_report(run.run_id)
    assert report["main"]["timeout_s"] == 30
    assert report["sidecar"]["timeout_s"] == 12
    assert report["main"]["status"] == "running"


def test_overdue_read_without_anyone_watching_creates_a_span(make_app):
    app = make_app(scheduler=False)
    client = app.test_client()
    run_id = client.post(
        "/api/runs",
        json={"order": "main_first", "main_timeout_s": 60, "sidecar_timeout_s": 60},
    ).get_json()["run_id"]
    store = app.extensions["store"]
    run = store.get(run_id)
    store.claim_producer()
    _produce(store, run)

    # Nobody polls for a while; the deadline passes.
    _force_overdue(run.main_deadline)
    _force_overdue(run.sidecar_deadline)

    # A read alone materializes the timeout record.
    report = client.get(f"/api/runs/{run_id}/timeouts").get_json()
    assert report["main"]["timed_out"] is True
    assert report["sidecar"]["timed_out"] is True
    assert len(report["main"]["spans"]) == 1
    assert report["main"]["spans"][0]["open"] is True
    assert report["main"]["spans"][0]["started"].endswith("Z")

    # Re-reading does not duplicate the span.
    again = client.get(f"/api/runs/{run_id}/timeouts").get_json()
    assert len(again["main"]["spans"]) == 1

    # The run's own JSON also carries the timeout view.
    listed = client.get(f"/api/runs/{run_id}").get_json()
    assert listed["timeouts"]["main"]["timed_out"] is True
    assert listed["has_timeout_record"] is True


def test_timeout_does_not_block_delivery(make_app):
    app = make_app(scheduler=False)
    client = app.test_client()
    run_id = client.post(
        "/api/runs", json={"order": "sidecar_first", "main_timeout_s": 60, "sidecar_timeout_s": 60}
    ).get_json()["run_id"]
    store = app.extensions["store"]
    run = store.get(run_id)
    store.claim_producer()
    _produce(store, run)
    _force_overdue(run.main_deadline)
    _force_overdue(run.sidecar_deadline)
    assert client.get(f"/api/runs/{run_id}/timeouts").get_json()["main"]["timed_out"]

    # A late main exit still delivers, as long as the other delivery conditions
    # (upload complete) are met. The probe read above saw the timeout; reading
    # the run again must still show the recorded span even though no side is
    # *currently* past its deadline.
    upload = store.claim_sidecar()
    _stage(store, upload, store.producer_path(run).read_bytes())
    assert store.complete_upload(upload, success=True)["accepted"]
    assert store.main_exit(run_id, 0, attempt_token=run.attempt_token)["accepted"]
    assert run.downloadable is True
    final = client.get(f"/api/runs/{run_id}").get_json()
    assert final["phase"] == "published"
    assert final["has_timeout_record"] is True
    assert final["timeouts"]["main"]["spans"]
    assert final["timeouts"]["sidecar"]["spans"]
    assert client.get(final["download_url"]).status_code == 200


def test_extension_ends_current_timeout_and_reoverrun_starts_new_span(make_app):
    app = make_app(scheduler=False)
    client = app.test_client()
    run_id = client.post(
        "/api/runs", json={"order": "main_first", "main_timeout_s": 60, "sidecar_timeout_s": 60}
    ).get_json()["run_id"]
    store = app.extensions["store"]
    run = store.get(run_id)
    store.claim_producer()
    _produce(store, run)
    _force_overdue(run.main_deadline)
    first = client.get(f"/api/runs/{run_id}/timeouts").get_json()
    assert len(first["main"]["spans"]) == 1 and first["main"]["spans"][0]["open"]

    # Extend into the future: the current timeout span ends.
    ext = client.post(
        f"/api/runs/{run_id}/timeout/extend", json={"side": "main", "seconds": 120}
    )
    assert ext.status_code == 200, ext.get_json()
    after_ext = client.get(f"/api/runs/{run_id}/timeouts").get_json()
    assert after_ext["main"]["timed_out"] is False
    assert len(after_ext["main"]["spans"]) == 1
    assert after_ext["main"]["spans"][0]["open"] is False
    assert after_ext["main"]["spans"][0]["ended"]
    assert after_ext["main"]["extension_s"] == 120

    # Overrunning the *new* deadline records a second, separate span.
    _force_overdue(run.main_deadline)
    second = client.get(f"/api/runs/{run_id}/timeouts").get_json()
    assert second["main"]["timed_out"] is True
    assert len(second["main"]["spans"]) == 2
    assert second["main"]["spans"][1]["open"] is True
    assert second["main"]["spans"][0]["ended"] != second["main"]["spans"][1]["started"]

    # The sidecar clock was not touched.
    assert second["sidecar"]["timed_out"] is False


def test_extension_that_does_not_clear_the_overrun_keeps_one_span(make_app):
    app = make_app(scheduler=False)
    client = app.test_client()
    run_id = client.post(
        "/api/runs", json={"order": "main_first", "main_timeout_s": 60}
    ).get_json()["run_id"]
    store = app.extensions["store"]
    run = store.get(run_id)
    store.claim_producer()
    _force_overdue(run.main_deadline, seconds_ago=30)  # 30s past the deadline
    client.get(f"/api/runs/{run_id}/timeouts")

    ext = client.post(
        f"/api/runs/{run_id}/timeout/extend", json={"side": "main", "seconds": 10}
    ).get_json()
    assert ext["accepted"] is True
    assert ext["timed_out"] is True  # 10s added but still 20s past the deadline
    report = client.get(f"/api/runs/{run_id}/timeouts").get_json()
    assert report["main"]["timed_out"] is True
    assert len(report["main"]["spans"]) == 1
    assert report["main"]["spans"][0]["open"] is True


def test_extension_is_refused_without_started_timed_side(make_app):
    app = make_app(scheduler=False)
    client = app.test_client()
    run_id = client.post("/api/runs", json={"order": "main_first"}).get_json()["run_id"]
    # The main clock starts only when dispatched.
    resp = client.post(
        f"/api/runs/{run_id}/timeout/extend", json={"side": "main", "seconds": 10}
    )
    assert resp.status_code == 409
    assert "not started" in resp.get_json()["reason"]

    bad = client.post(
        f"/api/runs/{run_id}/timeout/extend", json={"side": "nope", "seconds": 10}
    )
    assert bad.status_code == 409

    neg = client.post(
        f"/api/runs/{run_id}/timeout/extend", json={"side": "main", "seconds": -5}
    )
    assert neg.status_code == 400


def test_late_extension_cannot_touch_the_next_round(make_app):
    app = make_app(scheduler=False)
    client = app.test_client()
    run_id = client.post(
        "/api/runs", json={"order": "main_first", "main_timeout_s": 60}
    ).get_json()["run_id"]
    store = app.extensions["store"]
    run = store.get(run_id)
    store.claim_producer()
    _produce(store, run, exit_code=1)  # main fails, sidecar clock closed
    assert run.phase.value == "main_failed"

    # Attempt 1's sidecar deadline is closed; an extension must not leak into
    # the round that has not started yet.
    resp = client.post(
        f"/api/runs/{run_id}/timeout/extend", json={"side": "sidecar", "seconds": 300}
    )
    assert resp.status_code == 409
    assert "closed" in resp.get_json()["reason"]

    # Attempt 1 is closed entirely once a rerun starts.
    assert client.post(f"/api/runs/{run_id}/rerun").status_code == 200
    assert run.main_deadline.extension_s == 0

    late = client.post(
        f"/api/runs/{run_id}/timeout/extend", json={"side": "main", "seconds": 300}
    )
    assert late.status_code == 409
    assert "not started" in late.get_json()["reason"]  # attempt 2 unaffected
    assert run.main_deadline.extension_s == 0


def test_timeout_after_upload_success_is_refused(store):
    run = _make_run(store, plan={"order": "sidecar_first", "sidecar_timeout_s": 60})
    _produce(store, run)
    job = store.claim_sidecar()
    _stage(store, job, store.producer_path(run).read_bytes())
    assert store.complete_upload(job, success=True)["accepted"]
    assert run.sidecar_deadline.finished_at is not None
    resp = store.extend_timeout(run.run_id, "sidecar", 30)
    assert resp["accepted"] is False
    assert run.sidecar_deadline.extension_s == 0


def test_rerun_restarts_original_timeouts_and_keeps_old_round(make_app):
    app = make_app(scheduler=False)
    client = app.test_client()
    run_id = client.post(
        "/api/runs",
        json={"order": "main_first", "main_timeout_s": 45, "sidecar_timeout_s": 20},
    ).get_json()["run_id"]
    store = app.extensions["store"]
    run = store.get(run_id)
    store.claim_producer()
    _force_overdue(run.main_deadline)
    # Read while still live: this records attempt 1's timeout span.
    client.get(f"/api/runs/{run_id}/timeouts")
    assert run.main_deadline.spans and run.main_deadline.spans[-1].is_open
    # Extend before the exit; attempt 1 then fails late.
    client.post(f"/api/runs/{run_id}/timeout/extend", json={"side": "main", "seconds": 90})
    _produce(store, run, exit_code=1)  # attempt 1 fails
    attempt1_report = client.get(f"/api/runs/{run_id}/timeouts").get_json()
    assert attempt1_report["main"]["spans"]

    assert client.post(f"/api/runs/{run_id}/rerun").status_code == 200
    run = store.get(run_id)
    assert run.attempt == 2
    # Fresh clocks, original timeout values, no carried-over extension.
    assert run.main_deadline.started is False
    assert run.main_deadline.timeout_s == 45
    assert run.main_deadline.extension_s == 0
    assert run.sidecar_deadline.timeout_s == 20

    # The old round is kept with its full timeline.
    assert len(run.history) == 1
    old = run.history[0]["timeouts"]
    assert old["main"]["spans"] == attempt1_report["main"]["spans"]
    assert old["main"]["extension_s"] == 90
    listed = client.get(f"/api/runs/{run_id}").get_json()
    assert listed["timeouts"]["attempt"] == 2
    assert listed["has_timeout_record"] is True


def test_timeout_after_successful_upload_before_main_exit(store):
    """Sidecar finishing closes its clock; the main clock keeps running."""
    run = _make_run(store, plan={"order": "sidecar_first", "main_timeout_s": 60})
    store.claim_producer()
    _produce(store, run)  # sidecar clock starts
    job = store.claim_sidecar()
    _stage(store, job, store.producer_path(run).read_bytes())
    store.complete_upload(job, success=True)
    assert run.phase.value == "awaiting_main"
    assert run.sidecar_deadline.finished_at is not None

    _force_overdue(run.main_deadline)
    store.timeout_report(run.run_id)
    assert run.main_deadline.spans and run.main_deadline.spans[-1].is_open
    assert run.sidecar_deadline.spans == []

    # Main exits late but cleanly -> publishes; the main clock is finished and
    # the overrun segment ends at that moment (it stays on record).
    store.main_exit(run.run_id, 0, attempt_token=run.attempt_token)
    assert run.downloadable is True
    assert run.main_deadline.finished_at is not None
    assert len(run.main_deadline.spans) == 1
    assert run.main_deadline.spans[0].ended is not None
    assert store.timeout_report(run.run_id)["main"]["timed_out"] is False


def test_background_ticker_records_timeout_without_any_request(make_app):
    """The heartbeat materializes an overdue transition with nobody watching."""
    app = make_app(scheduler=False)  # ticker still runs, workers do not
    client = app.test_client()
    run_id = client.post(
        "/api/runs", json={"order": "main_first", "main_timeout_s": 60}
    ).get_json()["run_id"]
    store = app.extensions["store"]
    run = store.get(run_id)
    store.claim_producer()
    _force_overdue(run.main_deadline)
    store.tick()
    report = store.timeout_report(run_id)
    assert report["main"]["timed_out"] is True
    assert len(report["main"]["spans"]) == 1
    assert any(e.kind == "timeout-overdue" for e in run.events)

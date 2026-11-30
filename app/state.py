"""Run state machine for the night-time reconciliation delivery drill.

One *run* models one Kubernetes Job:

* a main container produces the reconciliation file and eventually exits;
* a sidecar uploads that file to a local upload directory.

Delivery rule (the whole point of the drill)::

    a run becomes PUBLISHED (success shown + download opened) only when the
    *same execution attempt* has both (a) a successful main-container exit
    and (b) a complete, verified sidecar upload.

Concurrency hazards handled here:

1. out-of-order completion - an upload that finishes before the main container
   exits still publishes once the main container exits 0;
2. late uploads - a result belonging to a discarded attempt (or to a superseded
   upload) is ignored and cannot change the live run's state or file;
3. failure isolation - a failed main container parks the run immediately, its
   artifacts are quarantined and never published, and a rerun starts a fresh
   attempt with a new token so old results are rejected.

Every attempt gets an unguessable ``attempt_token``; every upload gets its own
``upload_token``. A result must echo both, otherwise it is dropped.

Delivery deadlines are tracked per side (main container / sidecar). They are
observational: a timeout is recorded with its start/end segments, can be
extended by the operator while the side is still running, and never blocks the
delivery rule above.

The module is thread-safe: one RLock per run plus a store-wide RLock. The API
request handlers are the only writers; container workers interact via the API.
"""

from __future__ import annotations

import hashlib
import math
import os
import re
import secrets
import shutil
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Optional


class Phase(str, Enum):
    """Lifecycle phase of a run."""

    PRODUCING = "producing"          # main container running, no complete upload yet
    AWAITING_MAIN = "awaiting_main"  # upload done, main container still running
    PRODUCED = "produced"            # main exited 0, upload not done yet
    UPLOADING = "uploading"          # an upload job is in flight
    RETRYING = "retrying"            # upload failed; original file may be re-uploaded
    PUBLISHED = "published"          # main success + complete upload -> downloadable
    MAIN_FAILED = "main_failed"      # main container failed; artifacts never published


TERMINAL_PHASES = frozenset({Phase.PUBLISHED, Phase.MAIN_FAILED})

_CHUNK = 64 * 1024

# A sidecar upload assignment that never reports back is reclaimed after this
# many seconds and treated as a failed upload (operator may retry).
UPLOAD_LEASE_S = 120.0

# A main-container assignment whose process dies before reporting is reclaimed
# after this many seconds, so a crashed producer cannot park a run forever.
PRODUCER_LEASE_S = 180.0

# Per-side delivery deadlines. The operator sets both when the sample job is
# started; the main-container clock starts on its first dispatch and the sidecar
# clock starts when the source file is registered.
DEFAULT_MAIN_TIMEOUT_S = 300.0
DEFAULT_SIDECAR_TIMEOUT_S = 180.0

# One extension request may add at most this much time.
MAX_TIMEOUT_EXTENSION_S = 7 * 24 * 3600.0


def now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def iso_from_epoch(epoch: float) -> str:
    return (
        datetime.fromtimestamp(epoch, timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def new_token() -> str:
    return secrets.token_hex(8)


def safe_filename(name: str) -> str:
    """Reduce user input to a harmless single path component."""
    name = (name or "").strip().replace("\\", "/")
    name = name.rsplit("/", 1)[-1]
    name = re.sub(r"[^A-Za-z0-9._-]+", "_", name)
    name = name.strip("._") or "reconciliation"
    return name[:80]


def sha256_file(path: str | os.PathLike[str]) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(_CHUNK)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


@dataclass
class Event:
    at: str
    kind: str
    detail: str

    def as_dict(self) -> dict[str, str]:
        return {"at": self.at, "kind": self.kind, "detail": self.detail}


@dataclass
class UploadJob:
    """A sidecar upload assignment bound to one attempt and one upload."""

    run_id: str
    attempt: int
    attempt_token: str
    upload_token: str
    source_path: str
    staging_path: str
    expected_sha256: str
    expected_bytes: int
    simulate_failure: bool = False
    upload_delay: float = 0.0


@dataclass
class TimeoutSpan:
    """One uninterrupted stretch during which a side ended past its deadline.

    ``started`` is when the side was observed over the line; ``ended`` is None
    while the span is still open (i.e. the side is timed out right now).
    """

    started: str
    deadline: str
    ended: Optional[str] = None
    extension_granted: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "started": self.started,
            "deadline": self.deadline,
            "ended": self.ended,
            "open": self.ended is None,
            "extension_granted": self.extension_granted,
        }

    @property
    def is_open(self) -> bool:
        # A span with no end is open only until its extension ends it.
        return self.ended is None


@dataclass
class SideDeadline:
    """One side's deadline clock for one attempt.

    The deadline is a wall-clock epoch (``deadline``) so it can be shown and
    extended across processes; a monotonic anchor (``started_at``) makes the
    elapsed/remaining math immune to wall-clock jumps.
    """

    timeout_s: float
    started_wall: Optional[float] = None
    started_mono: Optional[float] = None
    deadline_wall: Optional[float] = None
    extension_s: float = 0.0
    extensions: list[dict[str, Any]] = field(default_factory=list)
    spans: list[TimeoutSpan] = field(default_factory=list)
    finished_at: Optional[str] = None

    # -- clock helpers ---------------------------------------------------
    @property
    def started(self) -> bool:
        return self.deadline_wall is not None

    @property
    def stopped(self) -> bool:
        """The clock no longer runs: the side met its goal or the attempt ended."""
        return self.finished_at is not None

    def remaining(self, now: Optional[float] = None) -> Optional[float]:
        if self.deadline_wall is None:
            return None
        anchor = now if now is not None else time.time()
        return self.deadline_wall - anchor

    def is_overdue(self, now: Optional[float] = None) -> bool:
        if self.deadline_wall is None or self.stopped:
            return False
        anchor = now if now is not None else time.time()
        return anchor >= self.deadline_wall

    # -- synchronization (caller holds the run lock) ---------------------
    def sync(self, now: Optional[float] = None) -> None:
        """Materialize overdue transitions that no request happened to trigger.

        The task master only mutates state; a run with nobody watching still
        needs its timeout spans to be complete. Every read path (API, worker
        claim) calls this first, so the record is correct whenever it is read.
        """
        if self.deadline_wall is None or self.finished_at is not None:
            return
        overdue = self.is_overdue(now)
        deadline = iso_from_epoch(self.deadline_wall or 0)
        open_span = self.spans[-1] if self.spans and self.spans[-1].is_open else None
        if overdue and open_span is None:
            self.spans.append(TimeoutSpan(deadline, deadline))
        elif not overdue and open_span is not None:
            open_span.ended = deadline

    def extend(self, seconds: float, at: str, now: Optional[float] = None) -> bool:
        """Push the deadline out by ``seconds``; return whether it now lies ahead.

        Landing the deadline in the future ends the current timeout span; if
        the side overruns the new deadline later, the next check opens a fresh
        span. An extension too small to clear the current overrun does not end
        the ongoing timeout. The extension is recorded with its request time so
        the timeline stays auditable.
        """
        if self.deadline_wall is None or self.finished_at is not None:
            return False
        anchor = now if now is not None else time.time()
        new_deadline = self.deadline_wall + float(seconds)
        into_future = new_deadline > anchor
        if into_future and self.spans and self.spans[-1].is_open:
            self.spans[-1].ended = at
        self.deadline_wall = new_deadline
        self.extension_s += float(seconds)
        self.extensions.append({"at": at, "seconds": float(seconds)})
        return into_future

    def as_dict(self, now: Optional[float] = None) -> dict[str, Any]:
        anchor = now if now is not None else time.time()
        remaining = self.remaining(anchor)
        # A finished clock is never "currently timed out", even if it overran;
        # the overrun is still visible in ``spans``.
        timed_out = self.is_overdue(anchor)
        if self.finished_at is not None:
            status = "finished"
        elif self.deadline_wall is None:
            status = "pending"
        elif timed_out:
            status = "timed_out"
        else:
            status = "running"
        return {
            "timeout_s": self.timeout_s,
            "status": status,
            "started": iso_from_epoch(self.started_wall) if self.started_wall else None,
            "deadline": iso_from_epoch(self.deadline_wall) if self.deadline_wall else None,
            "finished_at": self.finished_at,
            "extension_s": self.extension_s,
            "extensions": list(self.extensions),
            "remaining_s": (
                max(0.0, round(remaining, 3))
                if remaining is not None and self.finished_at is None
                else None
            ),
            "timed_out": timed_out,
            "spans": [span.as_dict() for span in self.spans],
        }


def _new_side_deadline(timeout_s: float) -> SideDeadline:
    return SideDeadline(timeout_s=float(timeout_s))


def _validate_timeout(value: Any, label: str) -> float:
    try:
        timeout = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{label} timeout must be a number of seconds")
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(f"{label} timeout must be a positive number of seconds")
    if timeout > MAX_TIMEOUT_EXTENSION_S:
        raise ValueError(f"{label} timeout is unreasonably large")
    return timeout



@dataclass
class Run:
    run_id: str
    filename: str
    lines: int
    created_at: str
    plan: dict[str, Any]
    # current attempt
    attempt: int = 0
    attempt_token: Optional[str] = None
    producer_claimed: bool = False
    producer_claimed_at: Optional[float] = None
    sidecar_claimed: bool = False
    retry_armed: bool = False
    file_ready: bool = False
    produced_path: Optional[str] = None
    produced_sha256: Optional[str] = None
    produced_bytes: int = 0
    main_exit_code: Optional[int] = None
    main_failed: bool = False
    uploaded: bool = False
    upload_token: Optional[str] = None
    upload_token_at: Optional[float] = None
    upload_attempts: int = 0
    last_upload_error: Optional[str] = None
    # delivery
    published_path: Optional[str] = None
    published_sha256: Optional[str] = None
    published_bytes: int = 0
    published_at: Optional[str] = None
    download_name: Optional[str] = None
    download_token: Optional[str] = None
    # Delivery deadlines, one per side. The timeout value is part of the plan
    # (set when the sample starts, kept across reruns); the clocks are per
    # attempt and archived into ``history`` when a rerun seals the attempt.
    main_deadline: SideDeadline = field(
        default_factory=lambda: _new_side_deadline(DEFAULT_MAIN_TIMEOUT_S)
    )
    sidecar_deadline: SideDeadline = field(
        default_factory=lambda: _new_side_deadline(DEFAULT_SIDECAR_TIMEOUT_S)
    )
    # archived earlier attempts (sealed on rerun)
    history: list[dict[str, Any]] = field(default_factory=list)
    events: list[Event] = field(default_factory=list)
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    # -- derived state ---------------------------------------------------
    @property
    def phase(self) -> Phase:
        if self.main_failed:
            return Phase.MAIN_FAILED
        if self.published_path is not None:
            return Phase.PUBLISHED
        if self.upload_token is not None:
            return Phase.UPLOADING
        if self.uploaded and self.main_exit_code is None:
            return Phase.AWAITING_MAIN
        if self.last_upload_error:
            return Phase.RETRYING
        if self.main_exit_code == 0:
            return Phase.PRODUCED
        return Phase.PRODUCING

    @property
    def is_terminal(self) -> bool:
        return self.phase in TERMINAL_PHASES

    @property
    def downloadable(self) -> bool:
        return self.phase is Phase.PUBLISHED and self.published_path is not None

    @property
    def can_retry_upload(self) -> bool:
        """Main succeeded, upload failed -> re-upload the original file."""
        return (
            self.main_exit_code == 0
            and self.file_ready
            and not self.uploaded
            and self.upload_token is None
            and self.last_upload_error is not None
            and not self.main_failed
        )

    @property
    def can_rerun(self) -> bool:
        """A failed main container may be rerun immediately."""
        return self.phase is Phase.MAIN_FAILED

    # -- logging / serialization ----------------------------------------
    def log(self, kind: str, detail: str) -> None:
        self.events.append(Event(now_iso(), kind, detail))

    def sync_timeouts(self) -> None:
        """Materialize overdue transitions, logging each newly opened segment."""
        before = [len(self.main_deadline.spans), len(self.sidecar_deadline.spans)]
        self.main_deadline.sync()
        self.sidecar_deadline.sync()
        for name, clock, count_before in zip(
            ("main", "sidecar"), (self.main_deadline, self.sidecar_deadline), before
        ):
            if len(clock.spans) > count_before:
                self.log(
                    "timeout-overdue",
                    f"attempt {self.attempt}: {name} passed its deadline "
                    f"({clock.spans[-1].deadline}); timeout recorded",
                )

    def timeouts(self) -> dict[str, Any]:
        """Live per-side timeout view (call ``sync`` on the clocks first)."""
        return {
            "attempt": self.attempt,
            "main": self.main_deadline.as_dict(),
            "sidecar": self.sidecar_deadline.as_dict(),
        }

    def has_timeout_record(self) -> bool:
        """True when this run or any sealed attempt recorded a timeout."""
        for deadline in (self.main_deadline, self.sidecar_deadline):
            if deadline.spans:
                return True
        return any(
            attempt.get("timeouts", {}).get("main", {}).get("spans")
            or attempt.get("timeouts", {}).get("sidecar", {}).get("spans")
            for attempt in self.history
        )

    def as_dict(self, *, base_url: str = "") -> dict[str, Any]:
        with self.lock:
            self.sync_timeouts()
            download_url = None
            if self.downloadable and self.download_token:
                download_url = (
                    f"{base_url}/runs/{self.run_id}/download/{self.download_token}"
                )
            return self._as_dict_locked(base_url=base_url, download_url=download_url)

    def _as_dict_locked(self, *, base_url: str, download_url: Optional[str]) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "filename": self.filename,
            "phase": self.phase.value,
            "attempt": self.attempt,
            "plan": dict(self.plan),
            "file_ready": self.file_ready,
            "main_exit_code": self.main_exit_code,
            "main_failed": self.main_failed,
            "uploaded": self.uploaded,
            "uploading": self.upload_token is not None,
            "upload_attempts": self.upload_attempts,
            "last_upload_error": self.last_upload_error,
            "downloadable": self.downloadable,
            "download_url": download_url,
            "download_name": self.download_name,
            "produced_sha256": self.produced_sha256,
            "produced_bytes": self.produced_bytes,
            "published_sha256": self.published_sha256,
            "published_bytes": self.published_bytes,
            "published_at": self.published_at,
            "can_retry_upload": self.can_retry_upload,
            "can_rerun": self.can_rerun,
            "lines": self.lines,
            "created_at": self.created_at,
            "timeouts": self.timeouts(),
            "has_timeout_record": self.has_timeout_record(),
            "history": list(self.history),
            "events": [e.as_dict() for e in self.events],
        }


class RunStore:
    """Thread-safe run registry plus the drill's filesystem layout.

    ::

        data/runs/<run_id>/attempt-<n>/<filename>       producer output
        data/uploads/<run_id>/attempt-<n>/<filename>    sidecar delivery staging
        data/published/<run_id>/attempt-<n>/<filename>  immutable delivered copy
        data/rejected/<run_id>/attempt-<n>/<filename>   quarantined failed files
    """

    def __init__(self, root: str | os.PathLike[str]):
        self.root = Path(root)
        self.runs_dir = self.root / "runs"
        self.uploads_dir = self.root / "uploads"
        self.published_dir = self.root / "published"
        self.rejected_dir = self.root / "rejected"
        for directory in (
            self.runs_dir,
            self.uploads_dir,
            self.published_dir,
            self.rejected_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)
        self._runs: dict[str, Run] = {}
        self._lock = threading.RLock()

    # -- creation / lookup ----------------------------------------------
    def create_run(
        self,
        *,
        filename: str = "reconciliation.csv",
        lines: int = 400,
        plan: Optional[dict[str, Any]] = None,
    ) -> Run:
        if not (0 <= lines <= 200_000):
            raise ValueError("lines must be between 0 and 200000")
        plan = dict(plan or {})
        main_timeout = _validate_timeout(
            plan.get("main_timeout_s", DEFAULT_MAIN_TIMEOUT_S), "main container"
        )
        sidecar_timeout = _validate_timeout(
            plan.get("sidecar_timeout_s", DEFAULT_SIDECAR_TIMEOUT_S), "sidecar"
        )
        plan["main_timeout_s"] = main_timeout
        plan["sidecar_timeout_s"] = sidecar_timeout
        run_id = new_token()[:12]
        (self.runs_dir / run_id / "attempt-1").mkdir(parents=True, exist_ok=False)
        run = Run(
            run_id=run_id,
            filename=safe_filename(filename),
            lines=int(lines),
            created_at=now_iso(),
            plan=plan,
            attempt=1,
            attempt_token=new_token(),
            main_deadline=_new_side_deadline(main_timeout),
            sidecar_deadline=_new_side_deadline(sidecar_timeout),
        )
        run.log("submitted", "attempt 1 accepted; job dispatched")
        with self._lock:
            self._runs[run_id] = run
        return run

    def get(self, run_id: str) -> Optional[Run]:
        with self._lock:
            return self._runs.get(run_id)

    def list_runs(self, *, base_url: str = "") -> list[dict[str, Any]]:
        with self._lock:
            runs = list(self._runs.values())
        runs.reverse()  # newest first (insertion order is creation order)
        return [run.as_dict(base_url=base_url) for run in runs]

    # -- deadline bookkeeping -------------------------------------------
    @staticmethod
    def _start_clock(clock: SideDeadline, timeout_s: float) -> None:
        """Start a side's clock once; later calls are idempotent."""
        if clock.started or clock.stopped:
            return
        wall = time.time()
        clock.timeout_s = float(timeout_s)
        clock.started_wall = wall
        clock.started_mono = time.monotonic()
        clock.deadline_wall = wall + float(timeout_s)

    def _sync_clocks(self, run: Run) -> None:
        run.sync_timeouts()

    def _finish_clock(self, clock: SideDeadline) -> None:
        """The side met its goal: stop the clock and close any open overrun.

        The overrun stays on record (``spans`` keeps the segment); closing it
        just means that side is no longer "currently timed out". Extending a
        deadline into the future is the other way a segment can end.
        """
        clock.sync()
        if clock.spans and clock.spans[-1].is_open:
            clock.spans[-1].ended = now_iso()
        clock.finished_at = clock.finished_at or now_iso()

    def tick(self) -> None:
        """Materialize timeout transitions for every run (background heartbeat)."""
        with self._lock:
            runs = list(self._runs.values())
        for run in runs:
            with run.lock:
                self._sync_clocks(run)

    def timeout_report(self, run_id: str) -> Optional[dict[str, Any]]:
        """Timeouts for the current attempt, materialized for a reader.

        Works whether or not anyone has the page open: the state is derived
        from the clocks and written back under the run lock before returning.
        """
        run = self.get(run_id)
        if run is None:
            return None
        with run.lock:
            self._sync_clocks(run)
            return run.timeouts()

    def extend_timeout(self, run_id: str, side: str, seconds: Any) -> dict[str, Any]:
        """Add seconds to a side's live deadline.

        Rules:
        * only the *current* attempt can be extended (a late request aimed at an
          earlier attempt is refused, never folded into the next round);
        * the extra time is added until the extension is applied - extension
          requests are not held one by one;
        * a side that has already met its goal cannot be extended.

        Extending a deadline that is in the future simply moves it; extending
        one that has already passed closes the current timeout span and the
        next overrun starts a fresh span.
        """
        side = (side or "").strip().lower()
        if side not in ("main", "sidecar"):
            return {"accepted": False, "reason": "side must be main or sidecar"}
        add = _validate_timeout(seconds, "extension")
        run = self.get(run_id)
        if run is None:
            return {"accepted": False, "reason": "unknown run"}
        with run.lock:
            self._sync_clocks(run)
            if run.is_terminal:
                return {
                    "accepted": False,
                    "reason": f"run is {run.phase.value}; attempt {run.attempt} is closed",
                }
            if run.main_exit_code is not None:
                return {
                    "accepted": False,
                    "reason": f"attempt {run.attempt} is closed; extension would apply to the next round",
                }
            clock = run.main_deadline if side == "main" else run.sidecar_deadline
            if clock.stopped:
                return {
                    "accepted": False,
                    "reason": f"{side} already met its delivery goal for attempt "
                    f"{run.attempt}; extension would apply to the next round",
                }
            if not clock.started:
                return {
                    "accepted": False,
                    "reason": f"{side} clock for attempt {run.attempt} has not started yet",
                }
            clock.extend(add, now_iso())
            clock.sync()
            run.log(
                "timeout-extended",
                f"attempt {run.attempt}: {side} deadline extended by {add:g}s; "
                f"new deadline {iso_from_epoch(clock.deadline_wall)}",
            )
            return {
                "accepted": True,
                "attempt": run.attempt,
                "side": side,
                "deadline": iso_from_epoch(clock.deadline_wall or 0),
                "timed_out": clock.is_overdue(),
            }

    # -- paths -----------------------------------------------------------
    def producer_path(self, run: Run) -> Path:
        return self.runs_dir / run.run_id / f"attempt-{run.attempt}" / run.filename

    def staging_path(self, run: Run) -> Path:
        return self.uploads_dir / run.run_id / f"attempt-{run.attempt}" / run.filename

    # -- producer (main container) --------------------------------------
    def claim_producer(self) -> Optional[dict[str, Any]]:
        """Atomically hand out one pending main-container assignment."""
        with self._lock:
            runs = list(self._runs.values())
        for run in runs:
            with run.lock:
                self._sync_clocks(run)
                self._expire_producer_lease(run)
                if (
                    run.is_terminal
                    or run.main_failed
                    or run.main_exit_code is not None
                    or run.producer_claimed
                ):
                    continue
                if not run.attempt_token:
                    continue
                run.producer_claimed = True
                run.producer_claimed_at = time.monotonic()
                # The main-container clock starts on the first dispatch.
                self._start_clock(run.main_deadline, float(run.plan["main_timeout_s"]))
                run.log("producer-dispatched", f"main container for attempt {run.attempt} started")
                run.log(
                    "timeout-started",
                    f"attempt {run.attempt}: main deadline {iso_from_epoch(run.main_deadline.deadline_wall or 0)} "
                    f"({run.main_deadline.timeout_s:g}s)",
                )
                return {
                    "run_id": run.run_id,
                    "attempt": run.attempt,
                    "attempt_token": run.attempt_token,
                    "filename": run.filename,
                    "lines": run.lines,
                    "producer_path": str(self.producer_path(run)),
                    "plan": dict(run.plan),
                }
        return None

    def _expire_producer_lease(self, run: Run) -> None:
        """Let a healthy producer pick the run up if the assigned one vanished.

        The attempt token is unchanged, so a zombie producer that wakes up later
        still passes the token check; registering the same deterministic file
        twice is idempotent, and the second exit report is rejected. This only
        prevents a crashed producer from parking the run indefinitely.
        """
        if not run.producer_claimed or run.producer_claimed_at is None:
            return
        if run.file_ready or run.main_exit_code is not None:
            return
        if time.monotonic() - run.producer_claimed_at < PRODUCER_LEASE_S:
            return
        run.log("producer-lease-expired", "main container did not report; assignment reclaimed")
        run.producer_claimed = False
        run.producer_claimed_at = None

    def register_produced(
        self,
        run_id: str,
        *,
        attempt_token: str,
        sha256: str,
        size: int,
    ) -> dict[str, Any]:
        """Main container reports that it finished writing its output file.

        The API re-reads the file from the shared volume and compares it with
        the producer's claim, so a partial or wrong file is never registered as
        a complete reconciliation.
        """
        run = self.get(run_id)
        if run is None:
            return {"accepted": False, "reason": "unknown run"}
        with run.lock:
            if run.is_terminal or run.main_failed or run.main_exit_code is not None:
                return {"accepted": False, "reason": "run is no longer accepting output"}
            if not attempt_token or not secrets.compare_digest(
                attempt_token, run.attempt_token or ""
            ):
                return {"accepted": False, "reason": "stale attempt"}
            path = self.producer_path(run)
            if not path.is_file():
                return {"accepted": False, "reason": "producer file missing"}
            try:
                disk_sha, disk_size = sha256_file(path)
            except OSError as exc:
                return {"accepted": False, "reason": f"producer file unreadable: {exc}"}
            if disk_sha != sha256 or disk_size != int(size):
                return {
                    "accepted": False,
                    "reason": "producer file does not match the reported digest",
                }
            if run.file_ready:
                return {"accepted": True, "reason": "already registered"}
            run.file_ready = True
            run.produced_path = str(path)
            run.produced_sha256 = disk_sha
            run.produced_bytes = disk_size
            # The sidecar clock starts when the source file is registered.
            self._start_clock(
                run.sidecar_deadline, float(run.plan["sidecar_timeout_s"])
            )
            run.log(
                "produced",
                f"{run.filename} written ({disk_size} bytes, sha256 {disk_sha[:12]}...)",
            )
            run.log(
                "timeout-started",
                f"attempt {run.attempt}: sidecar deadline "
                f"{iso_from_epoch(run.sidecar_deadline.deadline_wall or 0)} "
                f"({run.sidecar_deadline.timeout_s:g}s)",
            )
            return {"accepted": True, "reason": "registered"}

    def main_exit(
        self, run_id: str, exit_code: int, *, attempt_token: str
    ) -> dict[str, Any]:
        """Record the main container exit.

        Failure parks the run in MAIN_FAILED and quarantines its artifacts at
        once. Success publishes immediately if the upload already completed,
        otherwise the run waits for the sidecar.
        """
        run = self.get(run_id)
        if run is None:
            return {"accepted": False, "reason": "unknown run"}
        with run.lock:
            self._sync_clocks(run)
            if run.is_terminal or run.main_failed:
                return {"accepted": False, "reason": "run already failed"}
            if not attempt_token or not secrets.compare_digest(
                attempt_token, run.attempt_token or ""
            ):
                return {"accepted": False, "reason": "stale attempt"}
            if run.main_exit_code is not None:
                return {"accepted": False, "reason": "exit already recorded"}
            code = int(exit_code)
            # The main-container clock ends when its exit is accepted; whether
            # that exit was on time is recorded as a timeout span first.
            self._sync_clocks(run)
            if code != 0:
                self._fail_attempt(run, f"main container exited {code}", code)
                return {"accepted": True, "phase": run.phase.value}
            if not run.file_ready or not run.produced_path:
                self._fail_attempt(run, "main container exited 0 without a complete file", -1)
                return {"accepted": True, "phase": run.phase.value}
            run.main_exit_code = 0
            self._finish_clock(run.main_deadline)
            run.log("main-exit", "main container exited 0")
            if run.uploaded:
                self._publish(run)
            elif run.upload_token is not None:
                run.log("state", "upload in flight; publish follows a successful upload")
            else:
                run.log("state", "waiting for the sidecar upload")
            return {"accepted": True, "phase": run.phase.value}

    def _fail_attempt(self, run: Run, reason: str, code: int) -> None:
        # Snapshot the timeouts *before* quarantining: once the file is gone the
        # sidecar can no longer succeed, so its clock ends here. If it was past
        # the deadline, that overrun stays on record.
        self._sync_clocks(run)
        self._finish_clock(run.main_deadline)
        self._finish_clock(run.sidecar_deadline)
        run.main_failed = True
        run.main_exit_code = code
        run.upload_token = None
        run.upload_token_at = None
        run.uploaded = False
        run.retry_armed = False
        run.sidecar_claimed = False
        run.log("main-exit", f"main container failed: {reason}")
        self._quarantine(run)
        self._discard_staging(run)
        run.log(
            "state",
            "run FAILED; this attempt's file is not published; "
            "late upload results will be ignored; rerun is allowed",
        )

    def _quarantine(self, run: Run) -> None:
        src_dir = self.runs_dir / run.run_id / f"attempt-{run.attempt}"
        dest_dir = self.rejected_dir / run.run_id / f"attempt-{run.attempt}"
        if not src_dir.exists():
            return
        try:
            dest_dir.parent.mkdir(parents=True, exist_ok=True)
            if dest_dir.exists():
                shutil.rmtree(dest_dir)
            src_dir.replace(dest_dir)
        except OSError as exc:
            run.log("quarantine-failed", f"could not quarantine attempt files: {exc}")
            return
        run.log(
            "quarantine",
            f"attempt {run.attempt} files moved to {dest_dir.relative_to(self.root)}; never published",
        )
        run.produced_path = None
        run.produced_sha256 = None
        run.produced_bytes = 0
        run.file_ready = False

    def _discard_staging(self, run: Run) -> None:
        stage_dir = self.uploads_dir / run.run_id / f"attempt-{run.attempt}"
        if not stage_dir.exists():
            return
        shutil.rmtree(stage_dir, ignore_errors=True)
        run.log("staging-discarded", f"staged upload for attempt {run.attempt} discarded")

    # -- sidecar ---------------------------------------------------------
    def claim_sidecar(self) -> Optional[UploadJob]:
        """Atomically hand out one eligible upload assignment."""
        with self._lock:
            runs = list(self._runs.values())
        for run in runs:
            with run.lock:
                self._sync_clocks(run)
                self._expire_upload_lease(run)
                if not self._sidecar_eligible(run):
                    continue
                token = new_token()
                run.upload_token = token
                run.upload_token_at = time.monotonic()
                run.sidecar_claimed = True
                retry = run.last_upload_error is not None
                if retry:
                    run.retry_armed = False
                run.upload_attempts += 1
                fail_remaining = int(run.plan.get("upload_fail_remaining", 0) or 0)
                simulate = fail_remaining > 0
                if simulate:
                    run.plan["upload_fail_remaining"] = fail_remaining - 1
                run.log(
                    "upload-start",
                    f"sidecar upload #{run.upload_attempts} started"
                    + (" (failure injected)" if simulate else ""),
                )
                return UploadJob(
                    run_id=run.run_id,
                    attempt=run.attempt,
                    attempt_token=run.attempt_token or "",
                    upload_token=token,
                    source_path=run.produced_path or "",
                    staging_path=str(self.staging_path(run)),
                    expected_sha256=run.produced_sha256 or "",
                    expected_bytes=run.produced_bytes,
                    simulate_failure=simulate,
                    upload_delay=float(run.plan.get("upload_delay", 0) or 0),
                )
        return None

    def _sidecar_eligible(self, run: Run) -> bool:
        if run.is_terminal or run.main_failed or not run.file_ready:
            return False
        if run.uploaded or run.upload_token is not None or run.sidecar_claimed:
            return False
        if run.last_upload_error is not None and not run.retry_armed:
            return False  # a failed upload waits for an explicit retry
        order = run.plan.get("order", "main_first")
        if order == "main_first" and run.main_exit_code != 0:
            return False  # upload begins only after the main container succeeded
        return True

    def _expire_upload_lease(self, run: Run) -> None:
        """Reclaim an upload assignment whose worker died before reporting.

        A lease left over from a failed attempt is already invalidated by the
        attempt token, so this only ever runs for the live attempt. The run
        records the failure and is re-armed, letting a healthy sidecar pick the
        upload up again; the abandoned upload token is now stale, so the dead
        worker's late result is dropped.
        """
        if run.upload_token is None or run.upload_token_at is None:
            return
        if time.monotonic() - run.upload_token_at < UPLOAD_LEASE_S:
            return
        run.log("upload-lease-expired", "sidecar did not report within the lease; reclamation")
        run.upload_token = None
        run.upload_token_at = None
        run.sidecar_claimed = False
        run.uploaded = False
        run.last_upload_error = run.last_upload_error or "sidecar did not report; upload lease expired"
        run.retry_armed = True

    def complete_upload(
        self,
        job: UploadJob,
        *,
        success: bool,
        error: Optional[str] = None,
    ) -> dict[str, Any]:
        """Apply an upload result. Stale results change nothing.

        Returns ``{"accepted": bool, "phase": str, "reason": str}``.
        """
        run = self.get(job.run_id)
        if run is None:
            return {"accepted": False, "phase": "missing", "reason": "unknown run"}
        with run.lock:
            self._sync_clocks(run)
            # Identify a discarded attempt before the terminal check so the
            # reason is precise: an attempt-1 result arriving after attempt 2
            # published is "stale attempt", not merely "already terminal".
            if not job.attempt_token or not secrets.compare_digest(
                job.attempt_token, run.attempt_token or ""
            ):
                run.log("upload-ignored", "late upload result from a discarded attempt; ignored")
                return {
                    "accepted": False,
                    "phase": run.phase.value,
                    "reason": "stale attempt",
                }
            if run.is_terminal:
                run.log(
                    "upload-ignored",
                    f"late upload result for a {run.phase.value} run; ignored",
                )
                return {
                    "accepted": False,
                    "phase": run.phase.value,
                    "reason": "run already terminal",
                }
            if not secrets.compare_digest(job.upload_token, run.upload_token or ""):
                run.log("upload-ignored", "upload result superseded by a newer upload; ignored")
                return {
                    "accepted": False,
                    "phase": run.phase.value,
                    "reason": "stale upload",
                }

            run.upload_token = None
            run.upload_token_at = None
            run.sidecar_claimed = False

            if not success:
                run.last_upload_error = error or "sidecar upload failed"
                run.uploaded = False
                run.retry_armed = False
                run.log("upload-failed", run.last_upload_error)
                return {
                    "accepted": True,
                    "phase": run.phase.value,
                    "reason": run.last_upload_error,
                }

            ok, reason = self._verify_staged(job)
            if not ok:
                run.last_upload_error = reason
                run.uploaded = False
                run.retry_armed = False
                run.log("upload-failed", reason)
                return {"accepted": True, "phase": run.phase.value, "reason": reason}

            run.uploaded = True
            run.last_upload_error = None
            # The sidecar clock stops on a verified upload ("upload succeeded").
            self._finish_clock(run.sidecar_deadline)
            run.log(
                "upload-done",
                f"sidecar delivered {job.expected_bytes} bytes to "
                f"{self._rel(Path(job.staging_path))} (sha256 {job.expected_sha256[:12]}...)",
            )
            if run.main_exit_code == 0:
                self._publish(run)
            elif run.main_exit_code is None:
                run.log("state", "upload finished before main exit; waiting for main container")
            return {
                "accepted": True,
                "phase": run.phase.value,
                "reason": "published" if run.downloadable else "uploaded",
            }

    def _verify_staged(self, job: UploadJob) -> tuple[bool, str]:
        staging = Path(job.staging_path)
        if not staging.exists():
            return False, "uploaded file missing from the local upload directory"
        try:
            digest, size = sha256_file(staging)
        except OSError as exc:
            return False, f"uploaded file unreadable: {exc}"
        if digest != job.expected_sha256:
            return False, "uploaded file checksum mismatch"
        if size != job.expected_bytes:
            return False, "uploaded file size mismatch"
        return True, "ok"

    # -- publish ---------------------------------------------------------
    def _publish(self, run: Run) -> None:
        """Atomically deliver the uploaded file. Idempotent per attempt."""
        if run.published_path is not None:
            return
        staging = self.staging_path(run)
        dest_dir = self.published_dir / run.run_id / f"attempt-{run.attempt}"
        dest = dest_dir / run.filename
        tmp = dest_dir / f".{run.filename}.{new_token()}.part"
        try:
            dest_dir.mkdir(parents=True, exist_ok=True)
            digest = hashlib.sha256()
            size = 0
            with open(staging, "rb") as fsrc, open(tmp, "wb") as fdst:
                while True:
                    chunk = fsrc.read(_CHUNK)
                    if not chunk:
                        break
                    digest.update(chunk)
                    size += len(chunk)
                    fdst.write(chunk)
                fdst.flush()
                os.fsync(fdst.fileno())
            if digest.hexdigest() != run.produced_sha256 or size != run.produced_bytes:
                tmp.unlink(missing_ok=True)
                raise OSError("staged file changed before publishing")
            tmp.replace(dest)
        except OSError as exc:
            tmp.unlink(missing_ok=True)
            run.uploaded = False
            run.last_upload_error = f"publish failed: {exc}"
            run.log("publish-failed", run.last_upload_error)
            return
        run.published_path = str(dest)
        run.published_sha256 = digest.hexdigest()
        run.published_bytes = size
        run.published_at = now_iso()
        run.download_name = run.filename
        run.download_token = new_token()
        run.last_upload_error = None
        run.log(
            "published",
            f"DELIVERED {run.download_name} ({size} bytes, sha256 {digest.hexdigest()[:12]}...)",
        )

    # -- operator actions ------------------------------------------------
    def retry_upload(self, run_id: str) -> dict[str, Any]:
        """Re-open a failed upload for the *same* attempt and original file."""
        run = self.get(run_id)
        if run is None:
            return {"accepted": False, "reason": "unknown run"}
        with run.lock:
            if not run.can_retry_upload:
                return {
                    "accepted": False,
                    "reason": f"run is {run.phase.value}; retry requires a successful main "
                    "container and a failed upload",
                }
            run.retry_armed = True
            run.sidecar_claimed = False
            run.log("upload-retry-requested", "operator requested re-upload of the original file")
            return {"accepted": True, "phase": run.phase.value}

    def rerun(
        self, run_id: str, *, plan_updates: Optional[dict[str, Any]] = None
    ) -> dict[str, Any]:
        """Start a fresh attempt after a main-container failure.

        The failed attempt is archived in ``history``; a new attempt token makes
        every late result from the old attempt stale. Published files are keyed
        by run + attempt, so an old attempt can never overwrite the new one.
        """
        run = self.get(run_id)
        if run is None:
            return {"accepted": False, "reason": "unknown run"}
        with run.lock:
            if not run.can_rerun:
                return {
                    "accepted": False,
                    "reason": f"run is {run.phase.value}; rerun requires a failed main container",
                }
            self._sync_clocks(run)
            run.history.append(
                {
                    "attempt": run.attempt,
                    "phase": run.phase.value,
                    "main_exit_code": run.main_exit_code,
                    "upload_attempts": run.upload_attempts,
                    "reason": run.last_upload_error or "main container failed",
                    # The sealed attempt's timeline stays readable after the
                    # rerun resets the live clocks.
                    "timeouts": run.timeouts(),
                    "published_sha256": run.published_sha256,
                    "published_bytes": run.published_bytes,
                }
            )
            run.log("superseded", f"attempt {run.attempt} sealed; rerun requested")
            new_plan = dict(run.plan)
            if plan_updates:
                new_plan.update(plan_updates)
            # The originally entered timeouts are kept on a rerun; the counters
            # restart from them. Only an explicit plan update can change them.
            main_timeout = _validate_timeout(
                new_plan.get("main_timeout_s", run.main_deadline.timeout_s), "main container"
            )
            sidecar_timeout = _validate_timeout(
                new_plan.get("sidecar_timeout_s", run.sidecar_deadline.timeout_s), "sidecar"
            )
            new_plan["main_timeout_s"] = main_timeout
            new_plan["sidecar_timeout_s"] = sidecar_timeout
            # Re-arm the optional injected upload failure for the new attempt.
            new_plan["upload_fail_remaining"] = 1 if new_plan.get("upload_fail_once") else 0
            run.main_failed = False
            run.main_exit_code = None
            run.uploaded = False
            run.upload_token = None
            run.upload_token_at = None
            run.upload_attempts = 0
            run.last_upload_error = None
            run.retry_armed = False
            run.producer_claimed = False
            run.producer_claimed_at = None
            run.sidecar_claimed = False
            run.file_ready = False
            run.produced_path = None
            run.produced_sha256 = None
            run.produced_bytes = 0
            run.published_path = None
            run.published_sha256 = None
            run.published_bytes = 0
            run.published_at = None
            run.download_name = None
            run.download_token = None
            run.attempt += 1
            run.attempt_token = new_token()
            run.plan = new_plan
            # Fresh clocks for the new attempt: the timeout value is the one
            # originally entered (or updated), never the extra extension time.
            run.main_deadline = _new_side_deadline(main_timeout)
            run.sidecar_deadline = _new_side_deadline(sidecar_timeout)
            (self.runs_dir / run.run_id / f"attempt-{run.attempt}").mkdir(
                parents=True, exist_ok=True
            )
            run.log("rerun", f"attempt {run.attempt} accepted; main container restarting")
            return {"accepted": True, "phase": run.phase.value, "attempt": run.attempt}

    # -- download / helpers ----------------------------------------------
    def download_path(self, run_id: str, token: str) -> Optional[Path]:
        run = self.get(run_id)
        if run is None:
            return None
        with run.lock:
            if not run.downloadable or not run.download_token or not run.published_path:
                return None
            if not secrets.compare_digest(run.download_token, token):
                return None
            path = Path(run.published_path)
            return path if path.is_file() else None

    def _rel(self, path: Path) -> str:
        try:
            return str(path.relative_to(self.root))
        except ValueError:
            return str(path)

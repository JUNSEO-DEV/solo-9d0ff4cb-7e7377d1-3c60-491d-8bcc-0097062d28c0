"""In-process orchestrator used when the drill runs as a single Flask process.

In the compose deployment the producer and the sidecar are their own services
and this orchestrator is disabled (``DRILL_SCHEDULER=0`` / no in-process
workers). For a plain ``flask run`` (and for the tests) it starts the two
worker loops as threads against the same store, so the UI is fully usable
without any container runtime.
"""

from __future__ import annotations

import logging
import threading


class Orchestrator:
    """Owns the background job threads: in-process workers and the deadline ticker.

    The ticker is always on, even in compose mode where the producer/sidecar run
    as their own services: delivery deadlines must be materialized (and the
    timeout segments recorded) whether or not an operator has the page open.
    """

    def __init__(self, store, logger: logging.Logger | None = None, *, tick_s: float = 0.5):
        self.store = store
        self.logger = logger or logging.getLogger(__name__)
        self._workers = None
        self._started = False
        self._lock = threading.Lock()
        self._tick_s = tick_s
        self._tick_stop = threading.Event()
        self._ticker: threading.Thread | None = None

    def _run_ticker(self) -> None:
        while not self._tick_stop.wait(self._tick_s):
            try:
                self.store.tick()
            except Exception:  # never let the heartbeat die on one bad run
                self.logger.exception("deadline tick failed")

    def _ensure_ticker(self) -> None:
        with self._lock:
            if self._tick_stop.is_set():
                self._tick_stop = threading.Event()
            if self._ticker is not None and self._ticker.is_alive():
                return
            self._ticker = threading.Thread(
                target=self._run_ticker, name="drill-deadline-ticker", daemon=True
            )
            self._ticker.start()

    def start(self) -> None:
        with self._lock:
            if self._started:
                return
            # Imported here so compose mode, which never starts the scheduler,
            # does not pay for the worker module.
            from .workers import InProcessWorkers

            self._workers = InProcessWorkers(self.store).start()
            self._started = True
            self.logger.info("in-process producer/sidecar workers started")
        self._ensure_ticker()

    def ensure_ticker(self, interval: float = 0.5) -> None:
        """Start just the deadline heartbeat (compose mode: workers are external)."""
        self._tick_s = interval
        self._ensure_ticker()

    def wake(self) -> None:
        """Nudge the in-process workers after an operator action."""
        with self._lock:
            workers = self._workers
        if workers is not None:
            workers.wake()

    def shutdown(self, timeout: float = 5.0) -> None:
        self._tick_stop.set()
        self._ticker = None
        with self._lock:
            if self._workers is not None:
                self._workers.shutdown(timeout=timeout)
                self._workers = None
            self._started = False

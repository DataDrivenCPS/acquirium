"""Logging helpers shared by the server, drivers, and storage.

`configure_logging` is the single entry point for setting up the acquirium
log handlers and level (called from cli.py and the FastAPI lifespan).

`timed_debug` is a context manager used to bracket heavy operations with
entry/exit DEBUG lines plus elapsed milliseconds. Designed to be cheap when
the logger isn't at DEBUG (the time call still runs, but the formatting is
skipped by stdlib logging).
"""

from __future__ import annotations

import logging
import os
import threading
import time
from contextlib import contextmanager
from typing import Iterator


_LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"


def configure_logging(verbose: bool | None = None) -> None:
    """Install handler + set level for the `acquirium` logger tree.

    If `verbose` is None, falls back to ACQUIRIUM_VERBOSE in the environment.
    Re-callable — uses `force=True` so a previously installed basicConfig
    (e.g., from a module-level call during import) doesn't pin us at INFO.
    """
    if verbose is None:
        verbose = os.environ.get("ACQUIRIUM_VERBOSE") == "1"

    level = logging.DEBUG if verbose else logging.INFO

    # Root stays at INFO even in verbose mode: third-party libraries
    # (watertap/idaes/pyomo solvers, ...) propagate to root, and their DEBUG
    # output would drown the log. --verbose means DEBUG for acquirium.* only.
    logging.basicConfig(level=logging.INFO, format=_LOG_FORMAT, force=True)
    logging.getLogger("acquirium").setLevel(level)


def progress(items, message):
    """Report periodic counts while consuming a sized collection once."""
    start = last = time.monotonic()
    for index, item in enumerate(items, 1):
        yield item
        now = time.monotonic()
        if now - last >= 5:
            logging.getLogger("acquirium").info("%s (%d/%d in %.1fs)", message, index, len(items), now - start)
            last = now


class StartupProgress:
    """Log each readiness phase when it starts and report its elapsed time."""

    def __init__(self, logger: logging.Logger, *, total: int) -> None:
        self._logger = logger
        self._total = total
        self._current = 0

    @contextmanager
    def phase(self, message: str) -> Iterator[None]:
        self._current += 1
        label = f"  ({self._current}/{self._total}) {message}"
        self._logger.info("%s...", label)
        start = time.perf_counter()
        try:
            yield
        except BaseException:
            self._logger.error("%s (failed after %.1fs)", label, time.perf_counter() - start)
            raise
        else:
            self._logger.info("%s (done in %.1fs)", label, time.perf_counter() - start)


class PhaseTimes:
    """Add up the time spent in each named phase of a repeated operation.

    Inserting one large file takes hundreds of requests, so a DEBUG line for
    every step would drown the log. Callers wrap each step in ``phase`` and
    log ``summary()`` now and then. Phases must not nest, so that their times
    add up. Threads share the totals, which can then exceed the elapsed time.
    Nothing is recorded unless ``logger`` is at DEBUG.
    """

    def __init__(self, logger: logging.Logger) -> None:
        self._logger = logger
        self._lock = threading.Lock()
        self._totals: dict[str, tuple[int, float]] = {}

    @contextmanager
    def phase(self, name: str) -> Iterator[None]:
        if not self._logger.isEnabledFor(logging.DEBUG):
            yield
            return
        start = time.perf_counter()
        try:
            yield
        finally:
            elapsed = time.perf_counter() - start
            with self._lock:
                calls, total = self._totals.get(name, (0, 0.0))
                self._totals[name] = calls + 1, total + elapsed

    def drain(self) -> dict[str, tuple[int, float]]:
        """The calls and seconds of each phase since the last drain."""
        with self._lock:
            totals, self._totals = self._totals, {}
        return totals

    def summary(self) -> str:
        """Drain the phases into text, such as ``parse 41.0 ms, post 3275.1 ms/226``."""
        return ", ".join(f"{name} {seconds * 1000:.1f} ms" + (f"/{calls}" if calls > 1 else "")
                         for name, (calls, seconds) in self.drain().items())


# Where insert time goes in this process: the server's or a driver's.
insert_phases = PhaseTimes(logging.getLogger("acquirium.insert"))


@contextmanager
def timed_debug(logger: logging.Logger, msg: str, *args) -> Iterator[None]:
    """DEBUG-log entry + exit (with elapsed ms) around a block.

    Skip the cost entirely when DEBUG isn't enabled.
    """
    if not logger.isEnabledFor(logging.DEBUG):
        yield
        return
    start = time.perf_counter()
    logger.debug("→ " + msg, *args)
    try:
        yield
    finally:
        logger.debug("← " + msg + " (%.1f ms)", *args, (time.perf_counter() - start) * 1000.0)

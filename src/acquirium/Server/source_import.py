"""Share Escapement's one source import between the migration and file drivers.

Escapement seals a span of old readings into Parquet as soon as it has caught
up with them. A later reading in that span rewrites the span's files, so an
import that pauses between two files writes the same readings again and again.
A registered import defers those first seals until the loader is done.

Escapement keeps at most one source import, and keeps it across restarts. Two
kinds of loader share it here. Their ranges differ by one nanosecond, so that
the registration itself says whose it is, even to a server that just started:

- The migration command owns ``MIGRATION_RANGE``. Only the command finishes it,
  after verifying every stream, however often either server restarts.
- File drivers share ``DRIVER_RANGE``. Each holds it while it works through a
  backlog, and the last to let go finishes it. A driver that dies never lets
  go, so a hold also lapses when its driver has not renewed it in
  ``HOLD_SECONDS``. Otherwise nothing would seal again.

A deferral only saves rewriting. Losing one early costs disk writes, never
readings, so a driver need not ask whether it still has its hold.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from escapement import Engine

logger = logging.getLogger("acquirium.source_import")

# A migration copies one stream at a time, and a directory holds files in any
# order, so neither can declare a time prefix complete. Both take all of time.
MIGRATION_RANGE = (-(1 << 63), (1 << 63) - 1)
DRIVER_RANGE = (MIGRATION_RANGE[0], MIGRATION_RANGE[1] - 1)

# A driver renews its hold with each page it sends. Between two pages it can
# wait five minutes for publication (DRIVER_CAPACITY_RETRY_S) and read a file.
HOLD_SECONDS = 15 * 60


class ImportConflict(RuntimeError):
    """A source import that this server did not register is active."""


class SourceImport:
    """The file drivers' holds, and the registration they share.

    One lock covers each check of the registration and the change that follows
    it, so repeating a request whose reply was lost is safe. The holds live in
    memory: drivers are children of the server and restart with it.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._engine: Engine | None = None
        self._holds: dict[str, float] = {}  # holder -> when its hold lapses
        self._timer: threading.Timer | None = None

    def begin_migration(self, engine: Engine) -> None:
        """Register or resume the migration, taking over from file drivers."""
        with self._lock:
            self._attach(engine)
            pending = engine.pending_import("source")
            if pending == DRIVER_RANGE:
                engine.advance_import("source", DRIVER_RANGE[1])
                pending = None
            if pending is None:
                engine.begin_import("source", *MIGRATION_RANGE)
            elif pending != MIGRATION_RANGE:
                raise ImportConflict("A different source import is already active")

    def finish_migration(self, engine: Engine, wait) -> None:
        """Finish the migration once ``wait()`` returns. Drivers still working
        through a backlog get their own registration back."""
        with self._lock:
            self._attach(engine)
            pending = engine.pending_import("source")
            if pending == MIGRATION_RANGE:
                wait()
                engine.advance_import("source", MIGRATION_RANGE[1])
                self._sync()
            elif pending not in (None, DRIVER_RANGE):
                raise ImportConflict("A different source import is already active")

    def hold(self, engine: Engine, holder: str) -> None:
        """Defer first seals for ``holder``, or renew its hold."""
        with self._lock:
            self._attach(engine)
            self._holds[holder] = time.monotonic() + HOLD_SECONDS
            self._sync()

    def release(self, engine: Engine, holder: str) -> None:
        """End ``holder``'s hold, if it still has one."""
        with self._lock:
            self._attach(engine)
            self._holds.pop(holder, None)
            self._sync()

    def recover(self, engine: Engine) -> None:
        """Finish what the file drivers of a previous server left registered.
        Called before this server starts any driver."""
        with self._lock:
            self._attach(engine)
            self._sync()

    def close(self) -> None:
        """Stop watching for lapsed holds. Called before the engine closes."""
        with self._lock:
            self._attach(None)

    def _attach(self, engine: Engine | None) -> None:
        """Holds belong to one engine. Another one starts without any."""
        if engine is not self._engine:
            self._engine = engine
            self._holds.clear()
            self._watch()

    def _sync(self) -> None:
        """Make the registration match the holds, leaving any other loader's
        registration alone: it defers the same seals while it lasts."""
        now = time.monotonic()
        for holder in [h for h, lapses in self._holds.items() if lapses <= now]:
            del self._holds[holder]
            logger.warning("driver %s stopped renewing its import; old readings can seal again", holder)
        # Watch before touching the engine, so a failure there is retried.
        self._watch()
        pending = self._engine.pending_import("source")
        if self._holds and pending is None:
            self._engine.begin_import("source", *DRIVER_RANGE)
        elif not self._holds and pending == DRIVER_RANGE:
            self._engine.advance_import("source", DRIVER_RANGE[1])

    def _watch(self) -> None:
        """Wake when the next hold lapses."""
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        if self._holds:
            self._timer = threading.Timer(
                max(0.0, min(self._holds.values()) - time.monotonic()), self._lapse, args=(self._engine,))
            self._timer.daemon = True
            self._timer.start()

    def _lapse(self, engine: Engine) -> None:
        with self._lock:
            if engine is not self._engine:
                return
            try:
                self._sync()
            except Exception:
                logger.exception("could not finish the import of a stopped driver; "
                                 "the next file import or server start tries again")

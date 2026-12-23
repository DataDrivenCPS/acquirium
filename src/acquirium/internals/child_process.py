"""The protocol between ``ChildSupervisor`` and a child it starts.

Drivers (``acquirium.Drivers.runner``) and actors (``acquirium.actor_runner``)
each run as ``python -m <module>`` in their own process. The child talks to
the server over HTTP like any other client, so user code that crashes,
leaks, or blocks cannot take the server down with it.

- **stdin** carries one pickled start payload and then stays open. EOF on
  stdin means "stop": the supervisor closes it to stop the child, and the OS
  closes it if the supervisor dies, requesting a cooperative stop after setup.
- **stdout** carries one JSON status line once setup finishes,
  ``{"ok": true}`` or ``{"ok": false, "error": "..."}``, so setup failures
  reach whoever started the child. Drivers then send JSON health reports on
  the same pipe. Everything else the child writes to
  stdout is redirected to stderr.
- **stderr** is inherited, so child logs land in the server's log.
"""

from __future__ import annotations

import json
import logging
import os
import pickle
import signal
import sys
import threading
import traceback
from collections.abc import Callable
from typing import Any, BinaryIO, Protocol

from acquirium.internals._log import configure_logging

logger = logging.getLogger("acquirium.child")


class Runner(Protocol):
    def run(self) -> None: ...
    def stop(self) -> None: ...


def _report(status: BinaryIO, **message: Any) -> None:
    status.write(json.dumps(message).encode() + b"\n")
    status.flush()


def serve(start: Callable[[dict], Runner]) -> int:
    """Run one child: ``start(payload)`` sets it up, then its runner runs until stopped.

    Returns the process exit code. ``start`` runs user code and may never
    return; EOF on stdin during setup exits the process at once, while a
    configured runner is asked to stop and finishes its current work.
    """
    # Keep the real stdout for the status line and point fd 1 at stderr, so
    # stray prints from user code (or C extensions) cannot corrupt it.
    status = os.fdopen(os.dup(sys.stdout.fileno()), "wb")
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
    configure_logging()

    payload = pickle.load(sys.stdin.buffer)
    setup_finished = threading.Event()
    runner: Runner | None = None

    def _stop_on_eof() -> None:
        # A raw read keeps the daemon thread from holding Python's buffered
        # stdin lock while an unsuccessful setup exits the interpreter.
        while os.read(sys.stdin.fileno(), 1):
            pass
        if not setup_finished.is_set():
            os._exit(1)
        runner.stop()

    threading.Thread(target=_stop_on_eof, name="child-stdin", daemon=True).start()
    try:
        runner = start(payload)
    except BaseException as exc:
        logger.error("child %s failed to start:\n%s", payload.get("spec"), traceback.format_exc())
        _report(status, ok=False, error=f"{type(exc).__name__}: {exc}")
        return 1
    signal.signal(signal.SIGTERM, lambda *_: runner.stop())
    setup_finished.set()
    _report(status, ok=True)
    try:
        if hasattr(runner, "set_health_reporter"):
            runner.set_health_reporter(lambda health: _report(status, health=health))
        runner.run()
    except Exception:
        logger.exception("child %s stopped", payload.get("spec"))
        return 1
    return 0

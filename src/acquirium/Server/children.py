"""Child processes the server runs: configured drivers and actors.

Each child is ``python -m <runner module>`` speaking the protocol in
``acquirium.internals.child_process``: it reads one pickled payload, imports
user code, connects back to this server over HTTP, and reports setup on
stdout. Closing its stdin asks it to stop. User code therefore runs outside
the API process, where a hung or crashing callback can be killed.

With a log directory, each child's stderr (its logs, and its stdout, which
the child redirects there) is copied line by line to the server's stderr and
to ``<log directory>/<kind>s/<name>.log``. The file outlives the process, so
a crashed child's last words stay readable; at ``LOG_MAX_BYTES`` it moves to
``<name>.log.1``, replacing the previous one.
"""

from __future__ import annotations

import json
import logging
import math
from pathlib import Path
import pickle
import re
import subprocess
import sys
import threading
import time
from concurrent.futures import Future
from datetime import datetime, timezone
from typing import Any


logger = logging.getLogger("acquirium.children")
LOG_MAX_BYTES = 10 * 1024 * 1024


class ChildStartsUnavailable(RuntimeError):
    """The server cannot start child processes in its current mode."""


class ChildSupervisor:
    """Owns the child processes of one server process, keyed by name.

    Children report setup over stdout. Running children stop when stdin
    closes. Setup runs serially, so drivers' setup-time graph writes never
    race. Shutdown tracks children from spawn to exit and gives them one
    deadline to finish while the server can still accept their final writes.
    """

    def __init__(
        self, server_url: str, server_port: int, use_ssl: bool = False,
        *, start_disabled: str | None = None, log_directory: Path | None = None,
    ):
        self.server_url = server_url
        self.server_port = int(server_port)
        self.use_ssl = bool(use_ssl)
        # Without one, children inherit the server's stderr and keep no log file.
        self.log_directory = None if log_directory is None else Path(log_directory)
        self._children: dict[str, dict[str, Any]] = {}
        self._lock = threading.Lock()
        self._setup_lock = threading.Lock()
        self._shutdown_lock = threading.Lock()
        self._start_disabled = start_disabled

    @property
    def base_url(self) -> str:
        return f"{'https' if self.use_ssl else 'http'}://{self.server_url}:{self.server_port}"

    def start_driver(
        self,
        *,
        spec: str,
        config: dict,
        interval: float | None = None,
        name: str | None = None,
    ) -> dict[str, Any]:
        """Start a driver child and return its status after setup succeeds."""
        driver_section = config.get("driver", {})
        setup_timeout = float(driver_section.get("setup_timeout", 60.0))
        effective_interval = float(
            interval if interval is not None else driver_section.get("interval", 10.0)
        )
        if effective_interval <= 0:
            raise ValueError("driver interval must be greater than zero")
        return self.start_child(
            name or spec.rsplit(":", 1)[-1], "acquirium.Drivers.runner",
            {"spec": spec, "config": config, "interval": effective_interval},
            setup_timeout=setup_timeout,
            details={"kind": "driver", "spec": spec, "interval": effective_interval},
        )

    def start_child(
        self, name: str, module: str, payload: dict, *, setup_timeout: float, details: dict,
    ) -> dict[str, Any]:
        """Run ``python -m module`` with ``payload`` and return its status once setup succeeds.

        The payload gains this server's address. ``details`` must carry the
        child's ``kind`` and is reported with its status.
        """
        if not math.isfinite(setup_timeout) or setup_timeout <= 0:
            raise ValueError("setup_timeout must be finite and greater than zero")
        kind = details["kind"]
        with self._lock:
            self._check_starts_enabled()
        # Keep setup writes serial and let shutdown see children still in setup.
        with self._setup_lock:
            with self._lock:
                self._check_starts_enabled()
                if name in self._children:
                    raise ValueError(f"{kind.capitalize()} '{name}' is already running")
                proc = subprocess.Popen(
                    [sys.executable, "-m", module],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=None if self.log_directory is None else subprocess.PIPE,
                    # Let the server handle terminal Ctrl-C and stop its children.
                    start_new_session=True,
                )
                if self.log_directory is not None:
                    threading.Thread(
                        target=_copy_log, args=(proc, self.log_path(kind, name)),
                        name=f"{kind}-log", daemon=True,
                    ).start()
                record = {**details, "name": name, "proc": proc, "ready": False, "stopping": False}
                self._children[name] = record
            payload = {**payload, "server_url": self.server_url,
                       "server_port": self.server_port, "use_ssl": self.use_ssl}
            ready: Future[None] = Future()
            try:
                # The setup deadline also covers pipe I/O and a failed child's exit.
                threading.Thread(
                    target=_await_setup, args=(proc, payload, f"{kind.capitalize()} '{name}'", ready),
                    name=f"{kind}-setup", daemon=True,
                ).start()
                try:
                    ready.result(timeout=setup_timeout)
                except TimeoutError as error:
                    raise TimeoutError(
                        f"{kind.capitalize()} '{name}' setup timed out after {setup_timeout:g}s"
                    ) from error
            except BaseException:
                with self._lock:
                    if record["stopping"]:
                        self._check_starts_enabled()
                        raise
                    record["stopping"] = True
                proc.kill()
                proc.wait()
                self._forget(record)
                raise

            with self._lock:
                self._check_starts_enabled()
                record["started_at"] = datetime.now(timezone.utc).isoformat()
                record["ready"] = True
            logger.info("Started %s '%s' (pid=%d)", kind, name, proc.pid)
            return self._public_info(record)

    def log_path(self, kind: str, name: str) -> Path:
        """Where a child's log is kept; ``name`` may carry a ``<kind>:`` prefix."""
        if self.log_directory is None:
            raise KeyError("this server keeps no child logs")
        stem = re.sub(r"[^A-Za-z0-9._-]", "_", name.removeprefix(f"{kind}:"))
        return self.log_directory / f"{kind}s" / f"{stem}.log"

    def read_log(self, kind: str, name: str, *, lines: int = 100, offset: int | None = None) -> dict:
        """The last ``lines`` lines of a child's log, or everything after byte ``offset``.

        Returns ``{"text", "offset"}``; pass ``offset`` back to follow the log.
        An offset past the end means the log rotated, so reading restarts
        from the top of the new file. Raises ``KeyError`` if the child never ran.
        """
        path = self.log_path(kind, name)
        try:
            data = path.read_bytes()
        except FileNotFoundError:
            raise KeyError(f"No log for {kind} '{name}'") from None
        if offset is None:
            text = b"".join(data.splitlines(keepends=True)[-lines:]) if lines > 0 else b""
        else:
            text = data[offset if offset <= len(data) else 0:]
        return {"text": text.decode(errors="replace"), "offset": len(data)}

    def _check_starts_enabled(self) -> None:
        """Raise if starts are disabled. Call with the registry lock held."""
        if self._start_disabled is not None:
            raise ChildStartsUnavailable(self._start_disabled)

    def _forget(self, record: dict[str, Any]) -> None:
        """Drop a reaped child if its name still points to it."""
        proc = record["proc"]
        if proc.poll() is None:
            return
        if not record["ready"]:
            _signal_stop(proc)
        with self._lock:
            if self._children.get(record["name"]) is record:
                del self._children[record["name"]]

    def stop_driver(self, name: str, *, timeout: float = 10.0) -> dict[str, Any]:
        return self.stop_child(name, kind="driver", timeout=timeout)

    def stop_child(self, name: str, *, kind: str, timeout: float = 10.0) -> dict[str, Any]:
        """Ask a named child to stop and wait for its cleanup; kill it after ``timeout``."""
        with self._lock:
            record = self._children.get(name)
            if record is None or record["kind"] != kind or not record["ready"] or record["stopping"]:
                raise KeyError(f"No running {kind} named '{name}'")
            record["stopping"] = True

        _signal_stop(record["proc"])
        try:
            return self._wait_for_exit(record, timeout)
        finally:
            self._forget(record)

    @staticmethod
    def _wait_for_exit(record: dict[str, Any], timeout: float) -> dict[str, Any]:
        """Reap a child and report exit failures or shutdown timeouts."""
        name, kind, proc = record["name"], record["kind"], record["proc"]
        try:
            code = proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            logger.warning("%s '%s' did not exit within %.1fs; killing it", kind.capitalize(), name, timeout)
            proc.kill()
            proc.wait()
            return {"name": name, "stopped": False, "error": "shutdown timed out"}
        if code != 0 and record["ready"]:
            raise RuntimeError(f"{kind.capitalize()} '{name}' shutdown failed: exit code {code}")
        logger.info("Stopped %s '%s'", kind, name)
        return {"name": name, "stopped": True}

    def list_drivers(self) -> list[dict[str, Any]]:
        return self.children("driver")

    def children(self, kind: str) -> list[dict[str, Any]]:
        """The status of each started child of ``kind``, including one that exited."""
        with self._lock:
            records = [r for r in self._children.values()
                       if r["kind"] == kind and r["ready"] and not r["stopping"]]
        return [self._public_info(r) for r in records]

    def stop_all(self, *, timeout: float = 10.0) -> None:
        """Close the start gate and reap every child against one deadline."""
        with self._shutdown_lock:
            with self._lock:
                if self._start_disabled is None:
                    self._start_disabled = "The server is shutting down"
                records = list(self._children.values())
                for record in records:
                    record["stopping"] = True

            if not records:
                return
            deadline = time.monotonic() + timeout
            # Signal everyone before waiting so their cleanup runs concurrently.
            for record in records:
                proc = record["proc"]
                if record["ready"]:
                    _signal_stop(proc)
                else:
                    # The setup thread may still be writing to stdin.
                    proc.terminate()
            for record in records:
                try:
                    self._wait_for_exit(record, max(0.0, deadline - time.monotonic()))
                except RuntimeError as error:
                    logger.error("%s", error)
                finally:
                    self._forget(record)

    def _public_info(self, record: dict[str, Any]) -> dict[str, Any]:
        code = record["proc"].poll()
        if code is None:
            status = "running"
        elif code == 0:
            status = "stopped"
        else:
            status = f"failed: exit code {code}"
        hidden = {"kind", "proc", "ready", "stopping"}
        return {**{key: value for key, value in record.items() if key not in hidden},
                "pid": record["proc"].pid, "status": status}


def _await_setup(proc: subprocess.Popen, payload: dict, label: str, ready: Future[None]) -> None:
    """Send the setup payload and deliver the child's one-line reply to the supervisor."""
    assert proc.stdin is not None and proc.stdout is not None
    try:
        with proc.stdout:
            pickle.dump(payload, proc.stdin)
            proc.stdin.flush()
            line = proc.stdout.readline()
        status = json.loads(line) if line else {"ok": False, "error": None}
        if not status["ok"]:
            code = proc.wait()
            detail = status["error"] or f"process exited with code {code}"
            raise RuntimeError(f"{label} failed to start: {detail}")
    except BaseException as error:
        ready.set_exception(error)
    else:
        ready.set_result(None)


def _copy_log(proc: subprocess.Popen, path: Path) -> None:
    """Copy a child's stderr to the server's stderr and to ``path`` until the child exits.

    Each line is flushed to the file as it arrives, so the log is current
    even if the server later dies.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    stderr = getattr(sys.stderr, "buffer", None)
    log = path.open("ab")
    try:
        log.write(f"--- started pid {proc.pid} at {datetime.now(timezone.utc).isoformat()}\n".encode())
        log.flush()
        for line in iter(proc.stderr.readline, b""):
            if stderr is not None:
                stderr.write(line)
                stderr.flush()
            if log.tell() + len(line) > LOG_MAX_BYTES:
                log.close()
                path.replace(path.with_name(path.name + ".1"))
                log = path.open("ab")
            log.write(line)
            log.flush()
    finally:
        log.close()
        proc.stderr.close()


def _signal_stop(proc: subprocess.Popen) -> None:
    """Close the child's stdin, which its runner treats as a stop request."""
    try:
        assert proc.stdin is not None
        proc.stdin.close()
    except OSError:
        pass  # Already exited and the pipe is broken; wait() reports how.

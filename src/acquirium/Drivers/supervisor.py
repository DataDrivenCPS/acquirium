from __future__ import annotations

import json
import logging
import math
import pickle
import subprocess
import sys
import threading
import time
from concurrent.futures import Future
from datetime import datetime, timezone
from typing import Any


logger = logging.getLogger("acquirium.driver.supervis")


class DriverStartsUnavailable(RuntimeError):
    """The server cannot start drivers in its current mode."""


class DriverSupervisor:
    """Owns the driver processes of one server process, keyed by name.

    Children report setup over stdout. Running drivers stop when stdin closes.
    Setup runs serially. Shutdown tracks children from spawn to exit and
    gives them one deadline to finish while the server can still accept writes.
    """

    def __init__(
        self, server_url: str, server_port: int, use_ssl: bool = False,
        *, start_disabled: str | None = None,
    ):
        self.server_url = server_url
        self.server_port = int(server_port)
        self.use_ssl = bool(use_ssl)
        self._drivers: dict[str, dict[str, Any]] = {}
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
        """Start a child and return its status after setup succeeds."""
        driver_section = config.get("driver", {})
        setup_timeout = float(driver_section.get("setup_timeout", 60.0))
        if not math.isfinite(setup_timeout) or setup_timeout <= 0:
            raise ValueError("driver setup_timeout must be finite and greater than zero")
        effective_interval = float(
            interval if interval is not None else driver_section.get("interval", 10.0)
        )
        if effective_interval <= 0:
            raise ValueError("driver interval must be greater than zero")
        driver_name = name or spec.rsplit(":", 1)[-1]

        with self._lock:
            self._check_starts_enabled()
        # Keep setup writes serial and let shutdown see children still in setup.
        with self._setup_lock:
            with self._lock:
                self._check_starts_enabled()
                if driver_name in self._drivers:
                    raise ValueError(f"Driver '{driver_name}' is already running")
                proc = subprocess.Popen(
                    [sys.executable, "-m", "acquirium.Drivers.runner"],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    # Let the server handle terminal Ctrl-C and flush the drivers.
                    start_new_session=True,
                )
                record = {
                    "name": driver_name,
                    "spec": spec,
                    "interval": effective_interval,
                    "proc": proc,
                    "ready": False,
                    "stopping": False,
                }
                self._drivers[driver_name] = record
            payload = {
                "spec": spec,
                "config": config,
                "interval": effective_interval,
                "server_url": self.server_url,
                "server_port": self.server_port,
                "use_ssl": self.use_ssl,
            }
            ready: Future[None] = Future()
            try:
                # The setup deadline also covers pipe I/O and a failed child's exit.
                threading.Thread(
                    target=_await_setup, args=(proc, payload, driver_name, ready),
                    name="driver-setup", daemon=True,
                ).start()
                try:
                    ready.result(timeout=setup_timeout)
                except TimeoutError as error:
                    raise TimeoutError(
                        f"Driver '{driver_name}' setup timed out after {setup_timeout:g}s"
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
            logger.info(
                "Started driver '%s' (%s, interval=%.1fs, pid=%d)",
                driver_name, spec, effective_interval, proc.pid,
            )
            return self._public_info(record)

    def _check_starts_enabled(self) -> None:
        """Raise if starts are disabled. Call with the registry lock held."""
        if self._start_disabled is not None:
            raise DriverStartsUnavailable(self._start_disabled)

    def _forget(self, record: dict[str, Any]) -> None:
        """Drop a reaped child if its name still points to it."""
        proc = record["proc"]
        if proc.poll() is None:
            return
        if not record["ready"]:
            _signal_stop(proc)
        with self._lock:
            if self._drivers.get(record["name"]) is record:
                del self._drivers[record["name"]]

    def stop_driver(self, name: str, *, timeout: float = 10.0) -> dict[str, Any]:
        """Ask a named child to stop and wait for its cleanup."""
        with self._lock:
            record = self._drivers.get(name)
            if record is None or not record["ready"] or record["stopping"]:
                raise KeyError(f"No running driver named '{name}'")
            record["stopping"] = True

        _signal_stop(record["proc"])
        try:
            return self._wait_for_exit(record, timeout)
        finally:
            self._forget(record)

    @staticmethod
    def _wait_for_exit(record: dict[str, Any], timeout: float) -> dict[str, Any]:
        """Reap a child and report exit failures or shutdown timeouts."""
        name, proc = record["name"], record["proc"]
        try:
            code = proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            logger.warning("Driver '%s' did not exit within %.1fs; killing it", name, timeout)
            proc.kill()
            proc.wait()
            return {"name": name, "stopped": False, "error": "shutdown timed out"}
        if code != 0 and record["ready"]:
            raise RuntimeError(f"Driver '{name}' shutdown failed: exit code {code}")
        logger.info("Stopped driver '%s'", name)
        return {"name": name, "stopped": True}

    def list_drivers(self) -> list[dict[str, Any]]:
        with self._lock:
            records = [r for r in self._drivers.values() if r["ready"] and not r["stopping"]]
        return [self._public_info(r) for r in records]

    def stop_all(self, *, timeout: float = 10.0) -> None:
        """Close the start gate and reap every child against one deadline."""
        with self._shutdown_lock:
            with self._lock:
                if self._start_disabled is None:
                    self._start_disabled = "The server is shutting down"
                records = list(self._drivers.values())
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
        return {
            "name": record["name"],
            "spec": record["spec"],
            "interval": record["interval"],
            "started_at": record["started_at"],
            "pid": record["proc"].pid,
            "status": status,
        }


def _await_setup(proc: subprocess.Popen, payload: dict, name: str, ready: Future[None]) -> None:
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
            raise RuntimeError(f"Driver '{name}' failed to start: {detail}")
    except BaseException as error:
        ready.set_exception(error)
    else:
        ready.set_result(None)


def _signal_stop(proc: subprocess.Popen) -> None:
    """Close the child's stdin, which its runner treats as a stop request."""
    try:
        assert proc.stdin is not None
        proc.stdin.close()
    except OSError:
        pass  # Already exited and the pipe is broken; wait() reports how.

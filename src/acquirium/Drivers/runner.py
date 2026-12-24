"""Run one driver's tick loop, in its own process.

``ChildSupervisor`` starts each driver as ``python -m acquirium.Drivers.runner``;
``acquirium.internals.child_process`` describes how the two talk.
"""

from __future__ import annotations
from typing import TYPE_CHECKING

import logging
import os
import sys
import threading
import time
from pathlib import Path

from acquirium.internals._log import timed_debug as _timed_debug
from acquirium.internals.child_process import serve

if TYPE_CHECKING:
    from acquirium.Client.acquirium import Acquirium
    from acquirium.Drivers.Driver import Driver

logger = logging.getLogger("acquirium.driver.runner")

# Floor for graph-change polling. Ticks drive polling sources, while
# event drivers also flush independently.
# A fast tick must not turn into a fast poll of the server.
DEFAULT_GRAPH_POLL_INTERVAL = 10.0


class DriverRunner:
    """Own one driver instance and drive its tick loop.

    Lifecycle::

        runner = DriverRunner(driver_cls, cfg, aq, interval)
        runner.setup()
        runner.run()      # blocks until stop() is called from another thread
    """

    def __init__(
        self,
        driver_cls: type[Driver],
        driver_cfg: dict,
        acquirium_cli: Acquirium,
        interval: float,
    ):
        self.driver: Driver = driver_cls(acquirium_cli, driver_cfg)
        self.acquirium_cli = acquirium_cli
        self.interval = float(interval)
        if self.interval <= 0:
            raise ValueError("driver interval must be greater than zero")
        configured_poll = driver_cfg.get("driver", {}).get("graph_poll_interval")
        self.graph_poll_interval = (
            float(configured_poll)
            if configured_poll is not None
            else max(self.interval, DEFAULT_GRAPH_POLL_INTERVAL)
        )
        if self.graph_poll_interval <= 0:
            raise ValueError("graph_poll_interval must be greater than zero")
        self._last_graph_poll = 0.0
        self.source_version = 0
        self.logger = logging.getLogger(
            f"acquirium.driver.{type(self.driver).__name__}"
        )
        self._stop_event = threading.Event()
        self._health_lock = threading.Lock()
        self._health = None
        self.report_health = None

    def setup(self) -> None:
        """One-time driver setup.

        The supervisor starts drivers one at a time and waits for each setup,
        so setup-time graph writes cannot race each other.
        """
        self.driver.setup()
        self.driver._after_setup()
        # Seed after setup so the loop doesn't fire on_graph_change() for the
        # pre-existing graph or this driver's own setup insertions.
        self._last_graph_poll = time.monotonic()
        try:
            self.source_version = int(self.acquirium_cli.graph_status()["source_version"])
        except Exception:
            pass

    def run(self) -> None:
        """Tick immediately, then run ticks and graph checks on separate schedules."""
        name = type(self.driver).__name__
        self.logger.info("Starting driver runner for %s", name)
        if not self._stop_event.is_set():
            self._tick()
        next_tick = time.monotonic() + self.interval
        next_graph_poll = self._last_graph_poll + self.graph_poll_interval
        while not self._stop_event.is_set():
            timeout = max(0.0, min(next_tick, next_graph_poll) - time.monotonic())
            if self._stop_event.wait(timeout):
                break
            now = time.monotonic()
            if now >= next_graph_poll:
                self._poll_graph_version()
                next_graph_poll = time.monotonic() + self.graph_poll_interval
            if now >= next_tick:
                self._tick()
                # Schedule from completion to keep a full interval between
                # ticks even when a collection runs long.
                next_tick = time.monotonic() + self.interval
        self.logger.debug("driver loop exit: %s", name)
        try:
            self.driver._shutdown()
        except Exception:
            self.logger.exception("shutdown error")
            raise

    def stop(self) -> None:
        """Ask run() to exit after the current tick; cleanup happens there."""
        self._stop_event.set()

    def _poll_graph_version(self) -> None:
        """Fire on_graph_change() when the server's source generation advances,
        and refresh stream suspensions when its lifecycle revision moves.

        Polled on its own cadence rather than every tick: graph mutations are
        rare, while the tick interval is the driver's data cadence and may be
        far shorter. Version check failures (e.g. server briefly unreachable)
        must not skip the tick, so everything here is guarded.
        """
        now = time.monotonic()
        if now - self._last_graph_poll < self.graph_poll_interval:
            return
        self._last_graph_poll = now
        try:
            status = self.acquirium_cli.graph_status()
            source_version = int(status["source_version"])
        except Exception:
            return
        lifecycle = status.get("stream_lifecycle")
        if lifecycle is not None and lifecycle != getattr(self.driver, "_lifecycle_revision", lifecycle):
            # A deletion or undelete happened: an undeleted stream resumes
            # here, without restarting the driver or the server.
            try:
                self.driver._refresh_suspensions()
            except Exception:
                self.logger.exception("refreshing deleted streams failed")
            self._send_health()
        if source_version == self.source_version:
            return
        self.source_version = source_version
        try:
            self.driver._graph_changed()
        except Exception:
            self.logger.exception("rechecking unit conflicts failed")
        try:
            self.driver.on_graph_change()
        except Exception:
            self.logger.exception("on_graph_change error")

    def _tick(self) -> None:
        """Log a tick failure and leave the runner available for the next tick."""
        try:
            with _timed_debug(self.logger, "tick"):
                self.driver.tick()
        except Exception:
            self.logger.exception("tick error")
        self._send_health()

    def set_health_reporter(self, report):
        """Connect after the setup reply so no health message can overtake it."""
        self.report_health = report
        self.driver._activity_changed = self._send_health
        self._send_health()

    def _send_health(self):
        """Serialize changes from the tick loop and the event sender on one pipe."""
        if self.report_health is None:
            return
        try:
            with self._health_lock:
                health = self.driver.health()
                if health != self._health:
                    self.report_health(health)
                    self._health = health
        except Exception:
            self.logger.debug("health report failed", exc_info=True)


def _start(payload: dict) -> DriverRunner:
    """Import and set up the payload's driver.

    The payload is a dict with ``spec``, ``config``, ``interval``,
    ``server_url``, ``server_port``, and ``use_ssl``.
    """
    from acquirium.cli import _import_driver_class
    from acquirium.Client.acquirium import Acquirium
    from acquirium.internals.models import MAX_REQUEST_ROWS

    config = payload["config"]
    base_dir = config.get("__config_dir", os.getcwd())
    driver_cls = _import_driver_class(payload["spec"], base_dir=Path(base_dir))
    aq = Acquirium(
        server_url=payload["server_url"],
        server_port=payload["server_port"],
        use_ssl=payload["use_ssl"],
        insert_batch_rows=config.get("driver", {}).get("insert_batch_rows", MAX_REQUEST_ROWS),
    )
    runner = DriverRunner(driver_cls, config, aq, payload["interval"])
    runner.setup()
    return runner


if __name__ == "__main__":
    sys.exit(serve(_start))

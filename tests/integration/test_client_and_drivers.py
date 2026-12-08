"""Run configured drivers against the server through their HTTP process boundary."""

from __future__ import annotations

import os
import textwrap
import time

import requests

import acquirium as aq


def _poll(check, *, timeout: float, message: str):
    """Return the first result a readiness check produces before its deadline."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result is not None:
            return result
        time.sleep(0.25)
    raise AssertionError(f"timed out after {timeout}s: {message}")


DRIVER_SOURCE = """
from datetime import datetime, timedelta, timezone

from acquirium.Drivers.Driver import PollingIngestDriver
from counter_values import VALUE  # a sibling module: file specs put their directory on sys.path

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


class CounterDriver(PollingIngestDriver):
    def setup(self):
        # Driver output on stdout must not corrupt the runner's status line.
        print("counter driver starting")
        self.source_id = "counter"
        self.declare("count", property_uri="urn:test:counter")
        self.n = 0

    def read(self):
        self.n += 1
        self.add("count", VALUE, START + timedelta(seconds=self.n))

    def stop(self):
        if self.config["driver"].get("write_on_stop"):
            self.add("count", 99.0, START + timedelta(days=1))


class BrokenDriver(PollingIngestDriver):
    def setup(self):
        raise RuntimeError("setup exploded")

    def read(self):
        pass
"""


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_drivers_run_as_child_processes(tmp_path):
    # Configure a file-based driver that imports its value from a sibling module.
    driver_dir = tmp_path / "drivers"
    driver_dir.mkdir()
    (driver_dir / "counter_driver.py").write_text(textwrap.dedent(DRIVER_SOURCE))
    (driver_dir / "counter_values.py").write_text("VALUE = 7.0\n")
    config = tmp_path / "acquirium.toml"
    config.write_text(textwrap.dedent("""
        [server]
        data_dir = "data"
        port = 0
        exact_only = true

        [[drivers]]
        spec = "./drivers/counter_driver.py:CounterDriver"
        name = "counter"
        interval = 0.2
    """))

    client = aq.init(config=config, timeout=120)
    base = client.client.base_url
    try:
        def _running():
            """Return the configured driver's process information once it is running."""
            drivers = requests.get(f"{base}/drivers/list", timeout=10).json()["drivers"]
            mine = [d for d in drivers if d["name"] == "counter" and d["status"] == "running"]
            return mine[0] if mine else None

        info = _poll(_running, timeout=60, message="config driver running")
        pid = info["pid"]
        assert pid != os.getpid() and _pid_alive(pid)

        def _ingested():
            """Read enough points to show the child process is polling repeatedly."""
            frame = client.client.timeseries_df("urn:test:counter")
            return frame if frame.height >= 3 else None

        frame = _poll(_ingested, timeout=30, message="driver observations")
        assert set(frame["value"].to_list()) == {7.0}

        # A setup failure is reported to the caller with its reason.
        start = {
            "spec": "./drivers/counter_driver.py:BrokenDriver",
            "name": "broken",
            "config": {"__config_dir": str(tmp_path), "driver": {"interval": 1.0}},
        }
        response = requests.post(f"{base}/drivers/start", json=start, timeout=60)
        assert response.status_code == 400
        assert "setup exploded" in response.json()["detail"]
        assert [d for d in _running_names(base) if d == "broken"] == []

        # An explicit stop should reap the driver process.
        response = requests.post(f"{base}/drivers/stop", json={"name": "counter"}, timeout=30)
        assert response.status_code == 200
        assert response.json()["stopped"] is True
        assert not _pid_alive(pid)

        # Restart through the API and check that shutting the server down stops the driver too.
        start = {
            "spec": "./drivers/counter_driver.py:CounterDriver",
            "name": "counter",
            "config": {"__config_dir": str(tmp_path), "driver": {"interval": 0.2, "write_on_stop": True}},
        }
        response = requests.post(f"{base}/drivers/start", json=start, timeout=60)
        assert response.status_code == 200, response.text
        restarted = response.json()["driver"]["pid"]
    finally:
        aq.shutdown()
    _poll(lambda: True if not _pid_alive(restarted) else None,
          timeout=15, message="driver process exits with its server")
    reopened = aq.init(data_dir=tmp_path / "data", exact_only=True, timeout=120)
    try:
        frame = reopened.client.timeseries_df("urn:test:counter")
        assert 99.0 in frame["value"].to_list()
    finally:
        aq.shutdown()


def _running_names(base: str) -> list[str]:
    return [d["name"] for d in requests.get(f"{base}/drivers/list", timeout=10).json()["drivers"]]

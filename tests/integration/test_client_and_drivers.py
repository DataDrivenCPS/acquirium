"""The real client and driver processes against a real local server.

These cover the paths drivers take in production: inserts without a caller
request id, frames larger than the server's per-request row cap, error
messages surfacing to the client, and drivers running as child processes.
No Docker services are required.
"""

from __future__ import annotations

import os
import textwrap
import time
from datetime import datetime, timedelta, timezone

import polars as pl
import pytest
import requests

import acquirium as aq
from acquirium.Drivers.Driver import PollingIngestDriver
from acquirium.internals.models import TABLE_REQUEST_ROWS

pytestmark = pytest.mark.usefixtures("separate_server")

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _poll(check, *, timeout: float, message: str):
    """Return the first result a readiness check produces before its deadline."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result is not None:
            return result
        time.sleep(0.25)
    raise AssertionError(f"timed out after {timeout}s: {message}")


def _frame(rows: int, stream_name: str) -> pl.DataFrame:
    """Make a series of consecutive timestamped readings for one stream."""
    return pl.DataFrame({
        "ts": [START + timedelta(seconds=i) for i in range(rows)],
        "stream_name": [stream_name] * rows,
        "value": [float(i) for i in range(rows)],
    })


class _BulkDriver(PollingIngestDriver):
    """Returns one frame larger than the server's per-request cap."""

    rows = 3 * TABLE_REQUEST_ROWS + 5

    def setup(self) -> None:
        self.source_id = "bulk"
        self.declare("level", property_uri="urn:test:bulk-level")

    def collect(self) -> pl.DataFrame:
        return _frame(self.rows, "level")


def test_client_inserts_round_trip_without_request_ids(tmp_path):
    client = aq.init(data_dir=tmp_path, exact_only=True, timeout=120)
    try:
        client.register_streams([
            {"source_id": "gateway", "stream_name": "flow", "property_uri": "urn:test:flow",
             "value_kind": "numeric"},
            {"source_id": "gateway", "stream_name": "pressure", "property_uri": "urn:test:pressure",
             "value_kind": "numeric"},
        ])

        # Drivers rely on the client to create a request ID for both transports.
        first = client.insert_timeseries("gateway", "flow", [(START, 1.5)], wait=0)
        second = client.insert_timeseries_arrow("gateway", _frame(3, "pressure").to_arrow(), wait=0)
        assert isinstance(first, aq.WriteResult) and isinstance(second, aq.WriteResult)
        assert first.rows_inserted == 1 and second.rows_inserted == 3
        assert isinstance(first.receipts[0], aq.Receipt)
        snapshot = client.wait([second, first])
        assert snapshot["applied"] >= second.receipts[0].sequence

        flow = client.client.timeseries_df("urn:test:flow")
        assert flow["value"].to_list() == [1.5]
        pressure = client.client.timeseries_df("urn:test:pressure")
        assert pressure["value"].to_list() == [0.0, 1.0, 2.0]

        # The server's reason must reach the caller, not just the status code.
        with pytest.raises(requests.HTTPError, match="is not registered") as error:
            client.insert_timeseries_arrow("gateway", _frame(1, "unregistered").to_arrow())
        assert error.value.response.status_code == 400

        # Frames over the per-request cap go up as several requests.
        driver = _BulkDriver(client, {"server": {"data_dir": str(tmp_path)}})
        driver.setup()
        result = driver.insert_observations(driver.collect())
        assert len(result["receipts"]) == 3
        client.wait(result)
        level = client.client.timeseries_df("urn:test:bulk-level")
        assert level.height == _BulkDriver.rows
    finally:
        aq.shutdown()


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
        health = requests.get(f"{base}/drivers/inspect", params={"name": "counter"}, timeout=10).json()["driver"]
        assert health["pid"] == pid and health["sources"] == ["counter"]
        assert health["streams"] == {"total": 1, "active": 1}
        assert health["activity"]["last_rows"] == 1 and health["activity"]["last_write"]
        # The driver's own logging is kept in its log.
        log = requests.get(f"{base}/drivers/counter/logs", timeout=10).json()["text"]
        assert f"--- started pid {pid}" in log and "Starting driver runner" in log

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

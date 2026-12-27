"""A running producer can register a fresh stream after deletion."""

from __future__ import annotations

import textwrap
import time

import pytest
import requests

import acquirium as aq
from acquirium.internals.models import compute_stream_uri

pytestmark = pytest.mark.usefixtures("separate_server")

DRIVER_SOURCE = '''
from datetime import datetime, timezone

from acquirium.Drivers.Driver import PollingIngestDriver


class Pair(PollingIngestDriver):
    def setup(self):
        self.source_id = "pair"
        self.declare("kept")
        self.declare("gone")
        self.count = 0

    def read(self):
        now = datetime.now(timezone.utc)
        self.count += 1
        self.add("kept", float(self.count), now)
        self.add("gone", float(self.count), now)
'''


def _poll(check, *, timeout: float, message: str):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.1)
    raise AssertionError(f"timed out after {timeout}s: {message}")


def test_running_and_restarted_drivers_register_a_fresh_stream(tmp_path):
    (tmp_path / "pair_driver.py").write_text(textwrap.dedent(DRIVER_SOURCE))
    config = tmp_path / "acquirium.toml"
    config.write_text(textwrap.dedent("""
        [server]
        data_dir = "data"
        port = 0
        exact_only = true

        [[drivers]]
        spec = "./pair_driver.py:Pair"
        name = "pair"
        interval = 0.2
    """))
    client = aq.init(config=config, timeout=120)
    base = client.client.base_url
    kept = str(compute_stream_uri("pair", "kept"))
    gone = str(compute_stream_uri("pair", "gone"))

    def rows(uri):
        return client.client.timeseries_df(uri).height

    def driver():
        (info,) = [d for d in requests.get(f"{base}/drivers/list", timeout=10).json()["drivers"]
                   if d["name"] == "pair"]
        return info

    try:
        _poll(lambda: rows(gone) >= 3, timeout=60, message="driver readings")
        assert driver()["status"] == "running" and driver()["streams"] == {"active": 2, "total": 2}

        old_times = set(client.client.timeseries_df(gone)["ts"])
        preview = client.preview_stream_deletion(source_id="pair", stream_name="gone")
        assert [d["name"] for d in preview["drivers"]] == ["pair"]
        before = rows(kept)
        record = client.delete_stream(source_id="pair", stream_name="gone", expect=preview["expect"])
        assert record["status"] == "deleted" and "recreate" in preview["notice"]
        _poll(lambda: rows(kept) >= before + 5, timeout=30, message="peer still reporting")
        _poll(lambda: rows(gone) > 0, timeout=30, message="driver registered a fresh stream")
        assert old_times.isdisjoint(client.client.timeseries_df(gone)["ts"])
        assert driver()["status"] == "running"
        requests.post(f"{base}/drivers/stop", json={"name": "pair"}, timeout=45).raise_for_status()
        again = client.delete_stream(source_id="pair", stream_name="gone")
        kept_count = rows(kept)
        requests.post(f"{base}/drivers/start", json={
            "name": "pair", "spec": f"{tmp_path / 'pair_driver.py'}:Pair", "interval": 0.2,
            "config": {"__config_dir": str(tmp_path), "server": {"data_dir": str(tmp_path / "data")}},
        }, timeout=90).raise_for_status()
        assert record["engine_id"] != again["engine_id"]
        _poll(lambda: driver()["status"] == "running" and rows(kept) > kept_count and rows(gone) > 0,
              timeout=30, message="restarted driver registers both streams")
    finally:
        aq.shutdown()

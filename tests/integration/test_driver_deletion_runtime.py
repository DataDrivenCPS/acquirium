"""A driver child process while one of its streams is deleted and undeleted.

A real server runs a polling driver in its own process. Deleting one of its
two streams must leave the other reporting, show the driver as degraded
with the suspended stream, and let the driver report the stream again after
undelete without a restart. The test prints how long each step took.
"""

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


def test_a_running_driver_skips_a_deleted_stream_and_resumes_after_undelete(tmp_path):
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

        started = time.monotonic()
        preview = client.preview_stream_deletion(source_id="pair", stream_name="gone")
        previewed = time.monotonic()
        assert [d["name"] for d in preview["drivers"]] == ["pair"]
        before = rows(kept)
        record = client.delete_stream(source_id="pair", stream_name="gone", expect=preview["expect"])
        deleted = time.monotonic()
        assert record["status"] == "deleted"
        assert rows(gone) == 0

        # The next tick's mixed request is refused; the driver suspends the
        # stream and keeps reporting the other one.
        _poll(lambda: driver()["status"] == "degraded", timeout=30, message="driver degraded")
        degraded = time.monotonic()
        _poll(lambda: rows(kept) >= before + 5, timeout=30, message="unrelated stream keeps reporting")
        assert rows(gone) == 0
        info = requests.get(f"{base}/drivers/inspect", params={"name": "pair"}, timeout=10).json()["driver"]
        assert info["streams"] == {"active": 1, "total": 2}
        (suspended,) = info["suspended"]
        assert (suspended["stream_name"], suspended["reason"]) == ("gone", "deleted")
        assert suspended["request_id"] == record["request_id"]
        _poll(lambda: requests.get(f"{base}/drivers/inspect", params={"name": "pair"}, timeout=10)
              .json()["driver"]["suspended"][0]["skipped"] > 0, timeout=30, message="skipped readings counted")

        client.undelete_stream(source_id="pair", stream_name="gone", deletion=record["request_id"])
        undeleted = time.monotonic()
        _poll(lambda: rows(gone) > 0, timeout=30, message="stream reported again after undelete")
        resumed = time.monotonic()
        _poll(lambda: driver()["status"] == "running", timeout=30, message="driver running again")
        # Stop the child before the next deletion. Its replacement has
        # no process-local suspension list and must learn the block at setup.
        requests.post(f"{base}/drivers/stop", json={"name": "pair"}, timeout=45).raise_for_status()
        again = client.delete_stream(source_id="pair", stream_name="gone")
        kept_count = rows(kept)
        requests.post(f"{base}/drivers/start", json={
            "name": "pair", "spec": f"{tmp_path / 'pair_driver.py'}:Pair", "interval": 0.2,
            "config": {"__config_dir": str(tmp_path), "server": {"data_dir": str(tmp_path / "data")}},
        }, timeout=90).raise_for_status()
        _poll(lambda: driver()["status"] == "degraded" and rows(kept) > kept_count,
              timeout=30, message="restarted driver respects existing deletion")
        assert rows(gone) == 0
        client.undelete_stream(source_id="pair", stream_name="gone", deletion=again["request_id"])
        _poll(lambda: rows(gone) > 0, timeout=30, message="restarted driver resumes")

        print(f"\npreview {previewed - started:.3f}s, delete {deleted - previewed:.3f}s, "
              f"driver degraded after {degraded - deleted:.3f}s, "
              f"reporting resumed {resumed - undeleted:.3f}s after undelete")
    finally:
        aq.shutdown()

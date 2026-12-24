"""Polling, event and file drivers when the server deletes one of their
streams: one policy in the shared ingest path.

Each test runs drivers in process against an in-process server: the driver
sends its batch, the server refuses the deleted stream, the driver suspends
it and sends the rest, and undelete lets it report again.
"""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json

import polars as pl
import pytest

from acquirium.Client.client import StreamDeletingError
from acquirium.Drivers import Driver as driver_module
from acquirium.Drivers.Driver import EventIngestDriver, FileBatch, FileIngestDriver, PollingIngestDriver
from acquirium.internals.models import compute_stream_uri
from tests.epoch_helpers import epoch_server

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    with epoch_server(tmp_path_factory.mktemp("driver-deletion") / "data") as opened:
        yield opened


@pytest.fixture(autouse=True)
def no_long_retries(monkeypatch):
    # A stream being deleted is resent like a full inbox; do not wait for it.
    monkeypatch.setattr(driver_module, "DRIVER_CAPACITY_RETRY_S", 0)


def config(tmp_path, source, **driver):
    return {"driver": {"source_id": source, **driver}, "server": {"data_dir": str(tmp_path)},
            "__config_dir": str(tmp_path)}


def values(client, source, name):
    frame = client.client.timeseries_df(str(compute_stream_uri(source, name)))
    return frame["value"].to_list()


@contextmanager
def unreachable(client, replies=None):
    """Fail every insert as a lost network would. With ``replies`` the
    request reaches the server and only its reply is lost."""
    saved = {name: getattr(client, name) for name in ("insert_timeseries_batch", "insert_timeseries_arrow")}

    def fail(send):
        def call(*args, **kwargs):
            if replies is not None:
                replies.append(send(*args, **kwargs))
                raise ConnectionError("reply lost")
            raise ConnectionError("network down")
        return call

    for name, send in saved.items():
        setattr(client, name, fail(send))
    try:
        yield
    finally:
        for name, send in saved.items():
            setattr(client, name, send)


def wait_all(manager):
    manager.core.wait_for(manager.core.engine.status()["accepted"])


class Probe(PollingIngestDriver):
    """Reports two streams with ``add``, one reading per tick each."""

    def setup(self):
        self.declare("t1")
        self.declare("t2")
        self.step = 0

    def read(self):
        ts = T0 + timedelta(minutes=self.step)
        self.add("t1", float(self.step), ts)
        self.add("t2", 100.0 + self.step, ts)
        self.step += 1


def start(cls, client, tmp_path, source, **options):
    driver = cls(client, config(tmp_path, source, **options))
    driver.setup()
    driver._after_setup()
    return driver


def test_polling_driver_suspends_a_deleted_stream_and_resumes_after_undelete(server, tmp_path):
    manager, http, client = server
    source = "poll-src"
    driver = start(Probe, client, tmp_path, source)
    acks = []
    driver.tick()
    wait_all(manager)
    assert values(client, source, "t1") == [0.0]

    client.delete_stream(source_id=source, stream_name="t1")
    # The tick's batch mixes both streams: the server refuses it naming t1,
    # the driver drops t1's row and sends t2's under a derived request ID.
    driver.read()
    driver.when_accepted(lambda: acks.append("tick 1"))
    result = driver.flush()
    assert acks == ["tick 1"]
    assert result["rows_inserted"] == 1
    wait_all(manager)
    assert values(client, source, "t2") == [100.0, 101.0]
    assert values(client, source, "t1") == []
    health = driver.health()
    assert health["streams"] == {"total": 2, "active": 1}
    (suspended,) = health["suspended"]
    assert (suspended["stream_name"], suspended["reason"], suspended["skipped"]) == ("t1", "deleted", 1)
    # Later readings of t1 are dropped at add and counted; nothing loops.
    driver.tick()
    driver.tick()
    assert driver.health()["suspended"][0]["skipped"] == 3
    wait_all(manager)
    assert values(client, source, "t2") == [100.0, 101.0, 102.0, 103.0]

    # A restarted driver learns of the deletion before it registers.
    again = start(Probe, client, tmp_path, source)
    assert [s["stream_name"] for s in again.health()["suspended"]] == ["t1"]

    # Undelete: the next refresh (the runner's lifecycle poll) resumes t1,
    # which registers again and starts empty.
    client.undelete_stream(source_id=source, stream_name="t1")
    assert client.graph_status()["stream_lifecycle"] != driver._lifecycle_revision
    driver._refresh_suspensions()
    assert driver.health()["suspended"] == []
    driver.tick()
    wait_all(manager)
    assert values(client, source, "t1") == [4.0]


class Events(EventIngestDriver):
    def setup(self):
        self.declare("a")
        self.declare("b")


def test_event_driver_acknowledges_only_after_the_rest_is_accepted(server, tmp_path):
    manager, http, client = server
    source = "event-src"
    driver = Events(client, config(tmp_path, source))
    driver.setup()
    driver_module.IngestDriver._after_setup(driver)  # without the background flusher
    driver.add("a", 1.0, T0)
    driver.add("b", 2.0, T0)
    driver.flush()
    wait_all(manager)
    client.delete_stream(source_id=source, stream_name="a")

    acked = []
    driver.add("a", 3.0, T0 + timedelta(minutes=1))
    driver.add("b", 4.0, T0 + timedelta(minutes=1))
    driver.when_accepted(lambda: acked.append("message 1"))
    # The server cannot be reached: nothing is dropped and nothing acknowledged.
    with unreachable(client):
        with pytest.raises(ConnectionError):
            driver.flush()
    assert acked == [] and driver._queued_rows == 2
    driver.flush()
    assert acked == ["message 1"]
    wait_all(manager)
    assert values(client, source, "b") == [2.0, 4.0]

    # A batch of only the deleted stream is accepted as empty: acknowledged, no loop.
    driver.when_accepted(lambda: acked.append("message 2"))
    with driver._pending_lock:
        driver._pending.append((source, T0 + timedelta(minutes=2), "a", 5.0))
    driver.flush()
    assert acked == ["message 1", "message 2"] and driver._queued_rows == 0


def test_a_lost_reply_is_deduplicated_under_the_derived_request_id(server, tmp_path):
    manager, http, client = server
    source = "lost-src"
    driver = start(Probe, client, tmp_path, source)
    driver.tick()
    wait_all(manager)
    client.delete_stream(source_id=source, stream_name="t1")
    driver.read()
    batch_rows = list(driver._pending)
    replies = []
    with unreachable(client, replies):
        with pytest.raises(ConnectionError):
            driver.flush()
    accepted = manager.core.engine.status()["accepted"]
    result = driver.flush()
    # The resend carried the same derived ID: the engine returned the first receipt.
    assert manager.core.engine.status()["accepted"] == accepted
    assert result["receipts"][0]["sequence"] == replies[-1]["receipts"][0]["sequence"]
    assert batch_rows and len(batch_rows) == 2


def test_a_stream_still_being_deleted_is_never_dropped(server, tmp_path):
    manager, http, client = server
    source = "deleting-src"
    driver = start(Probe, client, tmp_path, source)
    driver.tick()
    wait_all(manager)
    ref = str(compute_stream_uri(source, "t1"))
    # Hold the stream as a deletion under way would.
    record = manager.lifecycle.begin(request_id="held", stream_uri=ref, source_id=source,
                                     stream_name="t1", engine_id=None)
    try:
        driver.read()
        with pytest.raises(StreamDeletingError):
            driver.flush()
        assert driver._queued_rows == 2 and driver.health()["suspended"] == []
    finally:
        manager.lifecycle.withdraw(record, "test")
    driver.flush()
    wait_all(manager)
    assert values(client, source, "t1") == [0.0, 1.0]


class Files(FileIngestDriver):
    def read(self, path, cursor):
        lines = path.read_text().splitlines()
        start = cursor or 0
        rows = [json.loads(line) for line in lines[start:]]
        for row in rows:
            self.declare(row["stream_name"])
        frame = pl.DataFrame({
            "ts": [T0 + timedelta(minutes=row["minute"]) for row in rows],
            "stream_name": [row["stream_name"] for row in rows],
            "value": [float(row["value"]) for row in rows],
        }) if rows else None
        return FileBatch(frame, len(lines))


def test_file_driver_advances_its_cursor_only_after_the_rest_is_accepted(server, tmp_path):
    manager, http, client = server
    source = "file-src"
    watch = tmp_path / "incoming"
    watch.mkdir()
    page = watch / "data.jsonl"
    page.write_text("\n".join(json.dumps(r) for r in (
        {"minute": 0, "stream_name": "x", "value": 1}, {"minute": 0, "stream_name": "y", "value": 2})) + "\n")
    driver = start(Files, client, tmp_path, source, watch_dir=str(watch), glob="*.jsonl")
    driver.tick()
    wait_all(manager)
    assert driver._cursors[str(page)] == 2
    client.delete_stream(source_id=source, stream_name="x")

    with page.open("a") as out:
        out.write(json.dumps({"minute": 1, "stream_name": "x", "value": 3}) + "\n")
        out.write(json.dumps({"minute": 1, "stream_name": "y", "value": 4}) + "\n")
    # An ambiguous failure leaves the cursor where it was.
    with unreachable(client):
        try:
            driver.tick()
        except ConnectionError:
            pass
    assert driver._cursors[str(page)] == 2
    driver.tick()
    assert driver._cursors[str(page)] == 4
    wait_all(manager)
    assert values(client, source, "y") == [2.0, 4.0]
    assert values(client, source, "x") == []
    assert driver.health()["suspended"][0]["skipped"] == 1
    # A page holding only the deleted stream still moves the cursor.
    with page.open("a") as out:
        out.write(json.dumps({"minute": 2, "stream_name": "x", "value": 5}) + "\n")
    driver.tick()
    assert driver._cursors[str(page)] == 5


def test_the_runner_refreshes_suspensions_when_the_lifecycle_moves(server, tmp_path):
    from acquirium.Drivers.runner import DriverRunner

    manager, http, client = server
    source = "runner-src"
    cfg = config(tmp_path, source, graph_poll_interval=0.001)
    runner = DriverRunner(Probe, cfg, client, interval=60)
    reports = []
    runner.report_health = reports.append
    runner.setup()
    runner._tick()
    wait_all(manager)
    deletion = client.delete_stream(source_id=source, stream_name="t2")
    runner._last_graph_poll = 0
    runner._poll_graph_version()
    assert [s["stream_name"] for s in runner.driver.health()["suspended"]] == ["t2"]
    assert reports[-1]["suspended"][0]["stream_name"] == "t2"
    client.undelete_stream(source_id=source, stream_name="t2", deletion=deletion["request_id"])
    runner._last_graph_poll = 0
    runner._poll_graph_version()
    assert runner.driver.health()["suspended"] == []
    assert reports[-1]["suspended"] == []
    runner._tick()
    wait_all(manager)
    assert values(client, source, "t2") == [101.0]


# ---------------------------------------------------------------- lifecycle races


def test_a_deletion_and_undelete_missed_between_polls_register_again(server, tmp_path):
    manager, http, client = server
    for source, refresh in (("missed-refresh", True), ("missed-insert", False)):
        driver = start(Probe, client, tmp_path, source)
        driver.tick()
        wait_all(manager)
        client.delete_stream(source_id=source, stream_name="t1")
        client.undelete_stream(source_id=source, stream_name="t1")
        # Nothing is suspended any more, but the deletion took the
        # registration the driver remembers out of the graph.
        if refresh:
            driver._refresh_suspensions()
        # Without a refresh, the failed insert finds the lifecycle moved,
        # refreshes and sends again within the same tick.
        driver.tick()
        wait_all(manager)
        assert values(client, source, "t1") == [1.0]
        assert values(client, source, "t2") == [100.0, 101.0]
        assert driver.health()["suspended"] == []


def test_dropped_readings_stay_dropped_when_a_lost_reply_is_resent_after_undelete(server, tmp_path):
    manager, http, client = server
    source = "resend-src"
    driver = start(Probe, client, tmp_path, source)
    driver.tick()
    wait_all(manager)
    client.delete_stream(source_id=source, stream_name="t1")
    driver.read()
    acked = []
    driver.when_accepted(lambda: acked.append("batch"))
    replies = []
    with unreachable(client, replies), pytest.raises(ConnectionError):
        driver.flush()
    # Every send that got through carried the derived ID and got one receipt.
    assert len({reply["receipts"][0]["sequence"] for reply in replies}) == 1 and acked == []
    client.undelete_stream(source_id=source, stream_name="t1")
    driver._refresh_suspensions()
    driver.register_declared()
    accepted = manager.core.engine.status()["accepted"]
    # The resend leaves t1's reading out under the same derived ID: the
    # engine returns the first receipt and accepts nothing new.
    result = driver.flush()
    assert manager.core.engine.status()["accepted"] == accepted
    assert result["receipts"][0]["sequence"] == replies[0]["receipts"][0]["sequence"]
    assert acked == ["batch"]
    driver.tick()
    wait_all(manager)
    assert values(client, source, "t1") == [2.0]
    assert values(client, source, "t2") == [100.0, 101.0, 102.0]


def test_repeated_deletions_keep_the_first_decision(server, tmp_path):
    manager, http, client = server
    source = "repeat-src"
    driver = start(Probe, client, tmp_path, source)
    driver.tick()
    wait_all(manager)
    first = client.delete_stream(source_id=source, stream_name="t1")
    driver.read()
    replies = []
    with unreachable(client, replies), pytest.raises(ConnectionError):
        driver.flush()
    client.undelete_stream(source_id=source, stream_name="t1", deletion=first["request_id"])
    driver._refresh_suspensions()
    driver.register_declared()  # as its next insert would
    second = client.delete_stream(source_id=source, stream_name="t1")
    driver._refresh_suspensions()
    assert driver.health()["suspended"][0]["request_id"] == second["request_id"]
    client.undelete_stream(source_id=source, stream_name="t1", deletion=second["request_id"])
    driver._refresh_suspensions()
    # Registering t1 again reconciles the plan, an engine request of its
    # own; count from after it.
    driver.register_declared()
    accepted = manager.core.engine.status()["accepted"]
    driver.flush()
    assert manager.core.engine.status()["accepted"] == accepted
    driver.tick()
    wait_all(manager)
    assert values(client, source, "t1") == [2.0]


def test_an_event_driver_resends_after_undelete_without_the_dropped_rows(server, tmp_path):
    manager, http, client = server
    source = "event-resend"
    driver = Events(client, config(tmp_path, source))
    driver.setup()
    driver_module.IngestDriver._after_setup(driver)
    driver.add("a", 1.0, T0)
    driver.add("b", 2.0, T0)
    driver.flush()
    wait_all(manager)
    client.delete_stream(source_id=source, stream_name="a")
    acked = []
    driver.add("a", 3.0, T0 + timedelta(minutes=1))
    driver.add("b", 4.0, T0 + timedelta(minutes=1))
    driver.when_accepted(lambda: acked.append("message"))
    with unreachable(client, []), pytest.raises(ConnectionError):
        driver.flush()
    client.undelete_stream(source_id=source, stream_name="a")
    driver._refresh_suspensions()
    driver.flush()
    assert acked == ["message"]
    driver.add("a", 5.0, T0 + timedelta(minutes=2))
    driver.flush()
    wait_all(manager)
    assert values(client, source, "a") == [5.0]
    assert values(client, source, "b") == [2.0, 4.0]


def test_a_file_page_is_resent_as_it_was_after_undelete(server, tmp_path):
    manager, http, client = server
    source = "file-resend"
    watch = tmp_path / "incoming"
    watch.mkdir()
    page = watch / "data.jsonl"
    rows = [{"minute": 0, "stream_name": "x", "value": 1}, {"minute": 0, "stream_name": "y", "value": 2}]
    page.write_text("".join(json.dumps(r) + "\n" for r in rows))
    driver = start(Files, client, tmp_path, source, watch_dir=str(watch), glob="*.jsonl")
    driver.tick()
    wait_all(manager)
    client.delete_stream(source_id=source, stream_name="x")
    with page.open("a") as out:
        out.write(json.dumps({"minute": 1, "stream_name": "x", "value": 3}) + "\n")
        out.write(json.dumps({"minute": 1, "stream_name": "y", "value": 4}) + "\n")
    replies = []
    with unreachable(client, replies), pytest.raises(ConnectionError):
        driver.tick()
    assert driver._cursors[str(page)] == 2
    assert len({reply["receipts"][0]["sequence"] for reply in replies}) == 1
    client.undelete_stream(source_id=source, stream_name="x")
    driver._refresh_suspensions()
    # Registering t1 again reconciles the plan, an engine request of its
    # own; count from after it.
    driver.register_declared()
    accepted = manager.core.engine.status()["accepted"]
    driver.tick()
    assert driver._cursors[str(page)] == 4
    assert manager.core.engine.status()["accepted"] == accepted
    with page.open("a") as out:
        out.write(json.dumps({"minute": 2, "stream_name": "x", "value": 5}) + "\n")
    driver.tick()
    wait_all(manager)
    assert values(client, source, "x") == [5.0]
    assert values(client, source, "y") == [2.0, 4.0]


class TwoSources(PollingIngestDriver):
    """One batch for two sources: ``m1/t`` and ``m2/u``."""

    def setup(self):
        self.declare("t", source_id="m1")
        self.declare("u", source_id="m2")
        self.step = 0

    def read(self):
        ts = T0 + timedelta(minutes=self.step)
        self.add("t", float(self.step), ts, source_id="m1")
        self.add("u", float(self.step), ts, source_id="m2")
        self.step += 1


def test_a_part_accepted_for_one_source_is_not_sent_again(server, tmp_path):
    manager, http, client = server
    driver = TwoSources(client, config(tmp_path, None))
    driver.setup()
    driver._after_setup()
    driver.tick()
    wait_all(manager)
    client.delete_stream(source_id="m1", stream_name="t")
    driver.read()
    send = client.insert_timeseries_arrow
    sent = []
    down = [True]

    def m2_unreachable(source, *args, **kwargs):
        sent.append(source)
        if source == "m2" and down[0]:
            raise ConnectionError("network down")
        return send(source, *args, **kwargs)

    client.insert_timeseries_arrow = m2_unreachable
    try:
        with pytest.raises(ConnectionError):
            driver.flush()
    finally:
        client.insert_timeseries_arrow = send
    # m1's part was refused, its row dropped, and nothing was left to send.
    client.undelete_stream(source_id="m1", stream_name="t")
    driver._refresh_suspensions()
    down[0] = False
    calls = len(sent)
    client.insert_timeseries_arrow = m2_unreachable
    try:
        driver.flush()
    finally:
        client.insert_timeseries_arrow = send
    assert sent[calls:] == ["m2"]
    driver.tick()
    wait_all(manager)
    assert values(client, "m1", "t") == [2.0]
    assert values(client, "m2", "u") == [0.0, 1.0, 2.0]


class Collector(PollingIngestDriver):
    def setup(self):
        self.declare("c1")
        self.declare("c2")
        self.step = 0

    def collect(self):
        ts = T0 + timedelta(minutes=self.step)
        self.step += 1
        return pl.DataFrame({"ts": [ts, ts], "stream_name": ["c1", "c2"],
                             "value": [float(self.step), 10.0 + self.step]})


def test_a_collected_frame_is_kept_while_a_stream_is_being_deleted(server, tmp_path):
    manager, http, client = server
    source = "collect-src"
    driver = start(Collector, client, tmp_path, source)
    driver.tick()
    wait_all(manager)
    record = manager.lifecycle.begin(request_id="held-collect", stream_uri=str(compute_stream_uri(source, "c1")),
                                     source_id=source, stream_name="c1", engine_id=None)
    try:
        with pytest.raises(StreamDeletingError):
            driver.tick()
    finally:
        manager.lifecycle.withdraw(record, "test")
    # The held frame goes first; the next one follows.
    driver.tick()
    wait_all(manager)
    assert values(client, source, "c2") == [11.0, 12.0, 13.0]
    assert values(client, source, "c1") == [1.0, 2.0, 3.0]


def test_a_changed_subset_after_a_lost_full_reply_is_a_new_write(server, tmp_path):
    """Document the at-least-once boundary when the retry payload changes."""
    manager, _, client = server
    source = "lost-full"
    driver = start(Probe, client, tmp_path, source)
    driver.read()
    replies = []
    with unreachable(client, replies), pytest.raises(ConnectionError):
        driver.flush()
    wait_all(manager)
    client.delete_stream(source_id=source, stream_name="t1")
    client.insert_timeseries_batch(source, {"t2": [(T0, 999.0)]})
    assert values(client, source, "t2") == [999.0]
    result = driver.flush()
    wait_all(manager)
    assert result["receipts"][0]["sequence"] != replies[0]["receipts"][0]["sequence"]
    assert values(client, source, "t2") == [100.0]

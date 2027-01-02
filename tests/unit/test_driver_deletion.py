"""Producers retry whole deliveries across source retirement and reply loss."""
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


def test_next_poll_starts_a_new_stream_without_disturbing_its_peer(server, tmp_path):
    manager, _, client = server
    source = "poll-src"
    driver = start(Probe, client, tmp_path, source)
    driver.tick()
    wait_all(manager)
    assert values(client, source, "t1") == [0.0]
    for step in (1, 2):
        client.delete_stream(source_id=source, stream_name="t1")
        assert values(client, source, "t1") == []
        driver.tick()
        wait_all(manager)
        assert values(client, source, "t1") == [float(step)]
        assert values(client, source, "t2") == [100.0 + i for i in range(step + 1)]


class Events(EventIngestDriver):
    def setup(self):
        self.declare("a")
        self.declare("b")


def test_event_driver_acknowledges_only_after_the_whole_batch_is_accepted(server, tmp_path):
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

    assert values(client, source, "a") == [3.0]
    driver.add("a", 5.0, T0 + timedelta(minutes=2))
    driver.when_accepted(lambda: acked.append("message 2"))
    driver.flush()
    wait_all(manager)
    assert acked == ["message 1", "message 2"] and driver._queued_rows == 0
    assert values(client, source, "a") == [3.0, 5.0]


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
        assert driver._queued_rows == 2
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


def test_file_driver_advances_its_cursor_only_after_the_whole_batch_is_accepted(server, tmp_path):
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
    assert values(client, source, "x") == [3.0]


def test_a_file_page_keeps_its_id_after_registration_and_reply_loss(server, tmp_path):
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
    accepted = manager.core.engine.status()["accepted"]
    driver.tick()
    assert driver._cursors[str(page)] == 4
    assert manager.core.engine.status()["accepted"] == accepted
    with page.open("a") as out:
        out.write(json.dumps({"minute": 2, "stream_name": "x", "value": 5}) + "\n")
    driver.tick()
    wait_all(manager)
    assert values(client, source, "x") == [3.0, 5.0]
    assert values(client, source, "y") == [2.0, 4.0]


def test_a_refused_file_does_not_block_the_files_after_it(server, tmp_path, caplog):
    manager, http, client = server
    source = "file-refused"
    watch = tmp_path / "incoming"
    watch.mkdir()

    def line(minute, value):
        return json.dumps({"minute": minute, "stream_name": "x", "value": value}) + "\n"

    # Minutes from 2026 to the year 3166, past the last time a store can hold.
    bad = watch / "a.jsonl"
    bad.write_text(line(600_000_000, 1))
    (watch / "b.jsonl").write_text(line(1, 2))
    driver = start(Files, client, tmp_path, source, watch_dir=str(watch), glob="*.jsonl")
    reads = []
    read = driver.read
    driver.read = lambda path, cursor: reads.append(path.name) or read(path, cursor)
    driver.tick()
    wait_all(manager)
    assert values(client, source, "x") == [2.0]
    assert set(driver._cursors) == {str(watch / "b.jsonl")}
    assert "a.jsonl were refused" in caplog.text
    # Later files still arrive, so only the report shows that one is missing.
    health = driver.health()
    assert not health["activity"]["write_failing"]
    assert [entry["file"] for entry in health["skipped_files"]] == [str(bad)]
    assert "400 error" in health["skipped_files"][0]["reason"]

    # An unchanged file is not read again, and later ones still are.
    (watch / "c.jsonl").write_text(line(2, 3))
    driver.tick()
    wait_all(manager)
    assert reads == ["a.jsonl", "b.jsonl", "b.jsonl", "c.jsonl"]
    assert "1 refused file(s) still skipped" in caplog.text
    assert values(client, source, "x") == [2.0, 3.0]

    # A changed graph may explain what was refused, so it is tried again.
    driver._graph_changed()
    driver.tick()
    assert reads.count("a.jsonl") == 2
    assert driver.health()["skipped_files"]

    # A corrected file is read from the start.
    bad.write_text(line(0, 1) + line(3, 4))
    driver.tick()
    wait_all(manager)
    assert values(client, source, "x") == [1.0, 2.0, 3.0, 4.0]
    assert driver._cursors[str(bad)] == 2 and not driver.health()["skipped_files"]


def test_a_refused_page_that_was_waiting_is_read_again(server, tmp_path):
    """The file may have been corrected while its page waited to be resent."""
    manager, http, client = server
    source = "file-refused-late"
    watch = tmp_path / "incoming"
    watch.mkdir()
    page = watch / "a.jsonl"
    page.write_text(json.dumps({"minute": 600_000_000, "stream_name": "x", "value": 1}) + "\n")
    driver = start(Files, client, tmp_path, source, watch_dir=str(watch), glob="*.jsonl")
    with unreachable(client), pytest.raises(ConnectionError):
        driver.tick()
    page.write_text(json.dumps({"minute": 0, "stream_name": "x", "value": 5}) + "\n")
    driver.tick()
    assert not driver._cursors and not driver._skipped
    driver.tick()
    wait_all(manager)
    assert values(client, source, "x") == [5.0]


@pytest.mark.parametrize("status, kind", [(500, "HTTPError"), (503, "HTTPError"), (400, "UnregisteredStreamError")])
def test_failures_that_can_pass_still_stop_the_tick(server, tmp_path, status, kind):
    """Skipping on these would lose readings the server never judged."""
    import requests
    from acquirium.Client.client import UnregisteredStreamError

    manager, http, client = server
    watch = tmp_path / "incoming"
    watch.mkdir()
    for name in ("a", "b"):
        (watch / f"{name}.jsonl").write_text(json.dumps({"minute": 0, "stream_name": "x", "value": 1}) + "\n")
    driver = start(Files, client, tmp_path, f"file-{status}", watch_dir=str(watch), glob="*.jsonl")
    response = requests.Response()
    response.status_code = status
    error = {"HTTPError": requests.HTTPError, "UnregisteredStreamError": UnregisteredStreamError}[kind](response=response)

    def fail(*args, **kwargs):
        raise error

    driver._submit = fail
    with pytest.raises(requests.HTTPError):
        driver.tick()
    assert not driver._cursors and not driver._skipped
    assert list(driver._unsent) == [str(watch / "a.jsonl")]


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
    # m1 has already been accepted after registration. Only m2 needs a retry.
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
    assert values(client, "m1", "t") == [1.0, 2.0]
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


def test_retry_after_deletion_preserves_a_correction_on_another_stream(server, tmp_path):
    """A lost reply must not turn an accepted batch into a new write."""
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
    assert result["receipts"][0]["sequence"] == replies[0]["receipts"][0]["sequence"]
    assert values(client, source, "t2") == [999.0]
    assert values(client, source, "t1") == []

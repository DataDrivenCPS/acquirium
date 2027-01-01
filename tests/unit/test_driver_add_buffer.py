"""Unit tests for the IngestDriver add()/flush() buffer — no server required."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from importlib import import_module
from threading import Event
from unittest.mock import MagicMock

import polars as pl
import pytest

from acquirium.Drivers import Driver as driver_module
from acquirium.Drivers.Driver import (
    DRIVER_CAPACITY_RETRY_S,
    DriverBufferFull,
    EventIngestDriver,
    FileBatch,
    FileIngestDriver,
    IngestDriver,
    PollingIngestDriver,
    UndeclaredStreamError,
    _json_observations,
)


# ------------------------------------------------------------------ fixtures


def make_aq() -> MagicMock:
    aq = MagicMock()
    aq.client = MagicMock()
    aq.insert_timeseries_arrow.return_value = {"ok": True, "rows_inserted": 0, "receipts": []}
    return aq


class AddDriver(PollingIngestDriver):
    """Reports readings one at a time, sMAP-style."""

    def setup(self) -> None:
        self.source_id = "sensors"
        self.declare("temp")
        self.declare("rh")

    def read(self) -> None:
        self.add("temp", 21.5)
        self.add("rh", 55.0)


class CollectDriver(PollingIngestDriver):
    """The pre-existing bulk style, which must keep working unchanged."""

    def setup(self) -> None:
        self.source_id = "sensors"
        self.declare("temp")

    def collect(self) -> pl.DataFrame:
        return pl.DataFrame({
            "ts": [datetime(2024, 1, 1, tzinfo=timezone.utc)],
            "stream_name": ["temp"],
            "value": [21.5],
        })


@pytest.mark.parametrize("dtype", [pl.Int64, pl.Object])
def test_driver_value_transport_preserves_large_integers(dtype):
    from acquirium.Drivers.Driver import _value_column

    values = [7, 2**53 + 1]
    column = pl.Series("value", values, dtype=dtype)
    transport = column.to_frame().select(_value_column(column)).to_arrow()
    assert transport["value"].to_pylist() == values


def make_driver(cls, tmp_path, **cfg):
    driver = cls(make_aq(), {"driver": {**cfg}, "server": {"data_dir": str(tmp_path)}})
    driver.setup()
    driver._after_setup()
    return driver


def inserted(driver) -> list[tuple[str, dict[str, list]]]:
    """Return [(source_id, {column: values})] for each insert call."""
    out = []
    for call in driver.aq.insert_timeseries_arrow.call_args_list:
        source_id, table = call[0]
        out.append((source_id, pl.from_arrow(table).to_dict(as_series=False)))
    return out


def test_add_batches_readings_until_flush(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    empty = {"ok": True, "rows_inserted": 0, "receipts": []}
    assert driver.flush() == empty

    # Buffer three samples across two streams without contacting the server.
    ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
    driver.add("temp", 21.5, ts)
    driver.add("rh", 55.0, ts)
    driver.add("temp", 22.0, ts + timedelta(minutes=1))
    driver.aq.insert_timeseries_arrow.assert_not_called()

    # One flush sends one batch. The next sees an empty buffer.
    driver.flush()
    assert driver.flush() == empty
    (source, columns), = inserted(driver)
    assert source == "sensors"
    assert columns["stream_name"] == ["temp", "rh", "temp"]
    assert columns["value"] == [21.5, 55.0, 22.0]


def test_add_defaults_timestamp_to_now_utc(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    before = datetime.now(timezone.utc)
    driver.add("temp", 21.5)
    driver.flush()

    (_, cols), = inserted(driver)
    ts = cols["ts"][0]
    assert ts.tzinfo is not None
    assert before <= ts <= datetime.now(timezone.utc)


def test_add_reads_naive_timestamps_as_utc(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    driver.add("temp", 21.5, datetime(2024, 1, 1, 12, 0))
    driver.flush()

    (_, cols), = inserted(driver)
    assert cols["ts"][0] == datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)


def test_add_converts_non_utc_timestamps(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    tz = timezone(timedelta(hours=-7))
    driver.add("temp", 21.5, datetime(2024, 1, 1, 5, 0, tzinfo=tz))
    driver.flush()

    (_, cols), = inserted(driver)
    assert cols["ts"][0] == datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)


# ------------------------------------------------------------------ tick lifecycle


def test_tick_reads_then_flushes(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    driver.tick()

    (source_id, cols), = inserted(driver)
    assert source_id == "sensors"
    assert cols["stream_name"] == ["temp", "rh"]


def test_collect_style_driver_still_works(tmp_path):
    driver = make_driver(CollectDriver, tmp_path)
    driver.tick()

    (source_id, cols), = inserted(driver)
    assert source_id == "sensors"
    assert cols["stream_name"] == ["temp"]
    assert cols["value"] == [21.5]


class Events(EventIngestDriver):
    def setup(self) -> None:
        self.source_id = "mqtt"
        self.declare("temp")


def eventually(condition, timeout=5.0):
    import time
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        time.sleep(0.01)


def test_event_driver_sends_a_burst_without_waiting_for_a_tick(tmp_path):
    driver = make_driver(Events, tmp_path, batch_interval=60)
    try:
        for value in (21.5, 22.0, 22.5):  # as if from a broker callback
            driver.add("temp", value)
        eventually(lambda: inserted(driver))
        (source_id, cols), = inserted(driver)
        assert source_id == "mqtt"
        assert cols["value"] == [21.5, 22.0, 22.5]
    finally:
        driver._shutdown()


@pytest.mark.parametrize("value", [float("inf"), -1, "0.1", False, True, float("nan"), 0])
def test_invalid_batch_interval_fails_before_startup(tmp_path, value):
    with pytest.raises(ValueError, match="driver.batch_interval"):
        make_driver(Events, tmp_path, batch_interval=value)


@pytest.mark.parametrize("option", ["flush_delay", "flush_idle", "flush_rows"])
def test_removed_batch_options_are_not_silently_ignored(tmp_path, option):
    with pytest.raises(ValueError, match=rf"{option}.*batch_interval"):
        make_driver(Events, tmp_path, **{option: 1})


class SmallBatches(Events):
    """Exercise full batches with two samples and keep the idle timer out of the way."""

    _batch_rows = 2
    _idle_seconds = 120


@pytest.mark.parametrize(("options", "seconds"), [({}, 0.1), ({"batch_interval": 0.01}, 0.01)])
def test_continuous_events_use_interval_from_first_sample(tmp_path, monkeypatch, options, seconds):
    """Observe the sender's deadline without relying on thread scheduling."""
    clock = MagicMock()
    monkeypatch.setattr(import_module("acquirium.Drivers.Driver"), "time", clock)
    driver = Events(make_aq(), {"driver": options, "server": {"data_dir": str(tmp_path)}})
    driver.setup()
    clock.monotonic.return_value = 0.0
    driver.add("temp", 1.0)
    # Keep the burst active until just before the expected deadline.
    for i in range(1, 10):
        clock.monotonic.return_value = seconds * i / 10
        driver.add("temp", float(i))
    wait = MagicMock(side_effect=lambda timeout: driver._stopping.set())
    monkeypatch.setattr(driver._changed, "wait", wait)
    driver._flush_promptly()
    wait.assert_called_once_with(pytest.approx(seconds / 10))


def test_pending_deadline_keeps_running_during_an_earlier_send(tmp_path, monkeypatch):
    """A sample that has already waited a whole interval should go out immediately."""
    clock = MagicMock()
    clock.monotonic.return_value = 0.0
    monkeypatch.setattr(import_module("acquirium.Drivers.Driver"), "time", clock)
    driver = make_driver(SmallBatches, tmp_path, batch_interval=60)
    entered, release, accepted = Event(), Event(), Event()

    def send(source, table, **kwargs):
        """Block the first admission while producers continue on the synthetic clock."""
        if not entered.is_set():
            entered.set()
            assert release.wait(5)
        return {"ok": True, "rows_inserted": len(table), "receipts": []}

    driver.aq.insert_timeseries_arrow.side_effect = send
    try:
        # A full batch wakes the sender even with both timers far in the future.
        driver.add("temp", 1.0)
        driver.add("temp", 2.0)
        assert entered.wait(2)
        clock.monotonic.return_value = 5.0
        driver.add("temp", 3.0)
        clock.monotonic.return_value = 64.0
        driver.when_accepted(accepted.set)
        assert not accepted.is_set()

        # No further samples or tick will wake the sender. The third sample
        # is 61 seconds old, even though its callback arrived just 2 seconds ago.
        clock.monotonic.return_value = 66.0
        release.set()
        assert accepted.wait(2)
        assert [cols["value"] for _, cols in inserted(driver)] == [[1.0, 2.0], [3.0]]
    finally:
        release.set()
        driver._shutdown()


def test_event_queue_counts_in_flight_rows_and_sends_full_batches_before_tail(tmp_path):
    """Rows arriving during a slow send stay bounded and keep their order."""
    driver = make_driver(SmallBatches, tmp_path, batch_interval=60)
    driver.max_buffered_rows = 5
    started, release, second = Event(), Event(), Event()

    def send(source, table, **kwargs):
        """Keep the first two rows in flight until the other three are buffered."""
        if not started.is_set():
            started.set()
            assert release.wait(5)
        else:
            second.set()
        return {"ok": True, "rows_inserted": len(table), "receipts": []}

    driver.aq.insert_timeseries_arrow.side_effect = send
    try:
        driver.add("temp", 1.0)
        driver.add("temp", 2.0)
        assert started.wait(2)
        for i in (3.0, 4.0, 5.0):
            driver.add("temp", i)
        with pytest.raises(DriverBufferFull):
            driver.add("temp", 6.0)
        release.set()
        assert second.wait(2)
        # The fifth observation belongs to a fresh partial batch. A tick
        # must drain that batch even though its deadline is far away.
        assert driver.flush()["rows_inserted"] == 1
        assert [cols["value"] for _, cols in inserted(driver)] == [[1.0, 2.0], [3.0, 4.0], [5.0]]
    finally:
        release.set()
        driver._shutdown()


def test_event_sender_retries_without_another_callback_or_tick(tmp_path):
    driver = make_driver(SmallBatches, tmp_path, batch_interval=60)
    driver._flush_retry = 0.01
    accepted = Event()
    submit = driver.aq.insert_timeseries_arrow
    submit.side_effect = [ConnectionError("offline"), {"ok": True, "rows_inserted": 2, "receipts": [1]}]
    try:
        driver.add("temp", 1.0)
        driver.when_accepted(accepted.set)
        driver.add("temp", 2.0)
        assert accepted.wait(2)
        first, retry = submit.call_args_list
        assert first.kwargs["request_id"] == retry.kwargs["request_id"]
        assert first.args[1].equals(retry.args[1])
    finally:
        driver._shutdown()


def test_full_batches_preserve_retry_order_and_acknowledgments(tmp_path):
    """A failed middle batch must retain its ID and prevent the tail passing it."""
    driver = SmallBatches(make_aq(), {"driver": {}, "server": {"data_dir": str(tmp_path)}})
    driver.setup()  # Keep the background sender stopped to make each drain explicit.
    driver.max_buffered_rows = 5
    accepted = []
    for i in range(5):
        driver.add("temp", float(i))
        driver.when_accepted(lambda i=i: accepted.append(i))
    with pytest.raises(DriverBufferFull):
        driver.add("temp", 5.0)

    submit = driver.aq.insert_timeseries_arrow
    pair = {"ok": True, "rows_inserted": 2, "receipts": [1]}
    single = {"ok": True, "rows_inserted": 1, "receipts": [2]}
    submit.side_effect = [pair, ConnectionError("offline"), pair, single, single]
    with pytest.raises(ConnectionError):
        driver.flush()
    assert accepted == [0, 1]
    driver.add("temp", 5.0)
    driver.when_accepted(lambda: accepted.append(5))
    assert driver.flush()["rows_inserted"] == 4
    assert accepted == list(range(6))
    assert [cols["value"] for _, cols in inserted(driver)] == [
        [0.0, 1.0], [2.0, 3.0], [2.0, 3.0], [4.0], [5.0],
    ]
    ids = [call.kwargs["request_id"] for call in submit.call_args_list]
    assert ids[1] == ids[2] and len(set(ids)) == 4


def test_acceptance_callbacks_wait_for_their_rows(tmp_path):
    driver = make_driver(Events, tmp_path)
    driver._shutdown()  # Stop the background flusher; flush by hand.
    accepted = []
    driver.add("temp", 1.0)
    driver.when_accepted(lambda: accepted.append("first"))
    driver.add("temp", 2.0)
    driver.when_accepted(lambda: accepted.append("second"))
    driver.aq.insert_timeseries_arrow.side_effect = ConnectionError("server down")
    with pytest.raises(ConnectionError):
        driver.flush()
    assert accepted == []
    driver.aq.insert_timeseries_arrow.side_effect = None
    driver.flush()
    assert accepted == ["first", "second"]
    assert inserted(driver)[-1][1]["value"] == [1.0, 2.0]
    # A callback with no rows before it runs at the next flush.
    driver.when_accepted(lambda: accepted.append("empty"))
    assert driver.flush()["rows_inserted"] == 0
    assert accepted == ["first", "second", "empty"]


def test_driver_implementing_neither_read_nor_collect_is_rejected(tmp_path):
    class Neither(PollingIngestDriver):
        def setup(self) -> None:
            self.source_id = "sensors"

    with pytest.raises(TypeError, match="must implement read"):
        Neither(make_aq(), {"driver": {}, "server": {"data_dir": str(tmp_path)}})


def test_flush_partitions_readings_by_explicit_and_default_sources(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    driver.declare("temp", source_id="site-a")
    driver.declare("temp", source_id="site-b")
    driver.add("temp", 21.5, source_id="site-a")
    driver.add("temp", 30.0, source_id="site-b")
    driver.add("temp", 22.0)
    driver.flush()

    by_source = {source: columns["value"] for source, columns in inserted(driver)}
    assert by_source == {"site-a": [21.5], "site-b": [30.0], "sensors": [22.0]}


@pytest.mark.parametrize(("failure", "message"), [
    pytest.param(RuntimeError("server down"), "server down", id="exception"),
    pytest.param({"ok": False, "rows_inserted": 0}, "reported failure", id="rejected"),
])
def test_failed_flush_retries_the_same_batch_before_newer_rows(tmp_path, failure, message):
    driver = make_driver(AddDriver, tmp_path)
    submit = driver.aq.insert_timeseries_arrow
    success = {"ok": True, "rows_inserted": 1, "receipts": []}
    submit.side_effect = [failure, success, success]
    accepted = []

    # The failed write must keep its readings and postpone its acknowledgment.
    driver.add("temp", 1.0)
    driver.when_accepted(lambda: accepted.append("first"))
    with pytest.raises(RuntimeError, match=message):
        driver.flush()
    assert accepted == []

    # Retrying sends the original batch with the original request ID before new readings.
    driver.add("temp", 2.0)
    driver.when_accepted(lambda: accepted.append("second"))
    assert driver.flush()["rows_inserted"] == 2
    assert [cols["value"] for _, cols in inserted(driver)] == [[1.0], [1.0], [2.0]]
    first, retry, newer = submit.call_args_list
    assert first.kwargs["request_id"] == retry.kwargs["request_id"] != newer.kwargs["request_id"]
    assert accepted == ["first", "second"]


def test_full_buffer_rejects_readings_until_the_pending_batch_is_sent(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    driver.max_buffered_rows = 2
    submit = driver.aq.insert_timeseries_arrow
    submit.side_effect = RuntimeError("server down")

    # Hitting the ceiling does not send a batch from add().
    driver.add("temp", 1.0)
    driver.add("temp", 2.0)
    with pytest.raises(DriverBufferFull, match="buffer is full"):
        driver.add("temp", 3.0)
    submit.assert_not_called()

    # A failed flush still counts against the ceiling and add() cannot retry it.
    with pytest.raises(RuntimeError, match="server down"):
        driver.flush()
    with pytest.raises(DriverBufferFull):
        driver.add("temp", 3.0)
    submit.assert_called_once()

    # A successful tick retries the old batch, freeing room for the next sample.
    submit.side_effect = None
    driver.tick()
    assert [cols["value"] for _, cols in inserted(driver)] == [
        [1.0, 2.0], [1.0, 2.0], [21.5, 55.0],
    ]
    driver.add("temp", 3.0)
    driver.add("temp", 4.0)
    with pytest.raises(DriverBufferFull):
        driver.add("temp", 5.0)


# ------------------------------------------------------------------ value kinds


@pytest.mark.parametrize("integer", [3, 2**53 + 1, 2**64 - 1])
def test_add_preserves_integers_alongside_text_and_floats(tmp_path, integer):
    driver = make_driver(AddDriver, tmp_path)
    driver.declare("state")
    driver.declare("count", value_kind="numeric")
    driver.add("state", "ON")
    driver.add("count", integer)
    driver.add("count", 7.5)
    driver.aq.insert_timeseries_batch.return_value = {"ok": True, "rows_inserted": 3, "receipts": []}
    driver.flush()

    # JSON keeps each scalar's type so the server can check numeric integers.
    driver.aq.insert_timeseries_arrow.assert_not_called()
    (source, streams), options = driver.aq.insert_timeseries_batch.call_args
    assert source == driver.source_id
    assert [value for _, value in streams["state"]] == ["ON"]
    assert [value for _, value in streams["count"]] == [integer, 7.5]
    assert type(streams["count"][0][1]) is int
    assert options["request_id"]


def test_add_is_available_on_the_shared_ingest_base(tmp_path):
    assert hasattr(IngestDriver, "add")
    assert hasattr(IngestDriver, "flush")


def test_ingest_driver_exposes_shared_timestamp_conversion(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    converted = driver.to_timestamp(
        pl.Series("Date", ["12/1/2024"]),
        pl.Series("Time", ["5:32:52 PM"]),
    )
    assert converted.to_list() == [
        datetime(2024, 12, 1, 17, 32, 52, tzinfo=timezone.utc)
    ]


def test_undeclared_observation_is_rejected(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    with pytest.raises(UndeclaredStreamError, match="was not declared"):
        driver.add("missing", 1.0)


def test_undeclared_bulk_observation_is_rejected(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    frame = pl.DataFrame({
        "ts": [datetime.now(timezone.utc)],
        "stream_name": ["missing"],
        "value": [1.0],
    })
    with pytest.raises(UndeclaredStreamError, match="undeclared streams"):
        driver.insert_observations(frame)


def test_null_only_batch_does_not_freeze_inferred_value_kind(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    driver.declare("optional")
    driver.add("optional", None)
    driver.flush()
    driver.add("optional", 3.0)
    driver.flush()

    specs = [
        spec
        for call in driver.aq.register_streams.call_args_list
        for spec in call.args[0]
        if spec["stream_name"] == "optional"
    ]
    assert specs and all("value_kind" not in spec for spec in specs)


def test_conflicting_redeclaration_after_registration_raises(tmp_path):
    driver = make_driver(AddDriver, tmp_path)
    driver.declare("state", property_uri="urn:first")
    driver.register_declared()
    with pytest.raises(ValueError, match="conflicting declaration"):
        driver.declare("state", property_uri="urn:second")


def test_graceful_shutdown_flushes_after_stopping_producer(tmp_path):
    class Events(EventIngestDriver):
        def setup(self) -> None:
            self.source_id = "events"
            self.declare("state")

        def stop(self) -> None:
            self.stopped = True

    driver = make_driver(Events, tmp_path)
    driver.add("state", "ON")
    driver._shutdown()
    assert driver.stopped is True
    assert inserted(driver)[0][1]["value"] == ["ON"]


def test_insert_resends_requests_refused_at_capacity_for_the_driver_budget(tmp_path):
    driver = make_driver(CollectDriver, tmp_path)
    observations = pl.DataFrame({
        "ts": [datetime(2024, 1, 1, tzinfo=timezone.utc)],
        "stream_name": ["temp"],
        "value": [1.0],
    })

    driver.insert_observations(observations)
    # The client resends a 503; a driver gives it longer than interactive calls.
    assert driver.aq.insert_timeseries_arrow.call_args.kwargs["retry_for"] == DRIVER_CAPACITY_RETRY_S


def test_insert_raises_other_http_errors(tmp_path):
    from requests import HTTPError

    driver = make_driver(CollectDriver, tmp_path)
    driver.aq.insert_timeseries_arrow.side_effect = HTTPError(
        "bad", response=MagicMock(status_code=400, headers={})
    )
    observations = pl.DataFrame({
        "ts": [datetime(2024, 1, 1, tzinfo=timezone.utc)],
        "stream_name": ["temp"],
        "value": [1.0],
    })
    with pytest.raises(HTTPError):
        driver.insert_observations(observations)
    assert driver.aq.insert_timeseries_arrow.call_count == 1


class BooleanDriver(PollingIngestDriver):
    def setup(self) -> None:
        self.source_id = "sensors"
        self.declare("running")
        self.declare("alarm", value_kind="text")

    def read(self) -> None:
        pass


def test_a_boolean_is_sent_as_a_boolean_for_the_server_to_store_by_kind(tmp_path) -> None:
    """The server stores it as 1.0 on a numeric stream and "True" on a text
    one (see test_booleans_follow_the_stream_kind)."""
    driver = make_driver(BooleanDriver, tmp_path)
    ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
    # Mixed with numbers, the values go as JSON, which keeps the booleans.
    driver.add("running", True, ts)
    driver.add("running", 3.5, ts)
    driver.add("alarm", False, ts)
    frame = driver.normalize_observations(driver._pending_frame(driver._pending))
    assert frame["value"].to_list() == [True, 3.5, False]
    assert _json_observations(frame) == {
        "running": [(1704067200000000000, True), (1704067200000000000, 3.5)],
        "alarm": [(1704067200000000000, False)]}

    # A column of booleans stays a Boolean Arrow column.
    typed = pl.DataFrame({"ts": [ts, ts], "stream_name": ["running", "alarm"], "value": [True, True]})
    assert driver.normalize_observations(typed).schema["value"] == pl.Boolean


def test_file_retry_keeps_the_page_and_acknowledged_sources_until_cursor_commit(tmp_path):
    from acquirium.Drivers.Driver import FileBatch, FileIngestDriver

    class Files(FileIngestDriver):
        def setup(self):
            super().setup()
            for source in ("a", "b"):
                self.declare("flow", source_id=source)

        def read(self, path, cursor):
            assert cursor is None
            return FileBatch(pl.DataFrame({
                "ts": [datetime(2026, 1, 1, tzinfo=timezone.utc)] * 2, "source_id": ["a", "b"],
                "stream_name": ["flow"] * 2, "value": [1., float(path.read_text())],
            }), 1)

    path = tmp_path / "page.csv"
    path.write_text("2")
    driver = make_driver(Files, tmp_path, source_id="files", watch_dir=str(tmp_path), glob="*.csv")
    reply = {"ok": True, "rows_inserted": 1, "receipts": [{"sequence": 1}]}
    driver.aq.insert_timeseries_arrow.side_effect = [reply, ConnectionError("lost reply"), reply]
    with pytest.raises(ConnectionError):
        driver.tick()
    assert not driver.state.get("cursors", {})
    activity = driver.health()["activity"]
    assert activity["last_rows"] == 2 and activity["write_failing"] and not activity["failing"]
    # The file changes while a replay is pending. The same ID must carry
    # the original page, and the acknowledged first source must stay done.
    path.write_text("9")
    driver.tick()
    first, lost, retry = driver.aq.insert_timeseries_arrow.call_args_list
    assert first.args[0] == "a" and lost.args[0] == retry.args[0] == "b"
    assert lost.kwargs["request_id"] == retry.kwargs["request_id"]
    assert retry.args[1]["value"].to_pylist() == [2.]
    assert driver.state.get("cursors") == {str(path): 1}
    assert not driver.health()["activity"]["write_failing"]
    reopened = make_driver(Files, tmp_path, source_id="files", watch_dir=str(tmp_path), glob="*.csv")
    assert reopened.state.get("cursors") == {str(path): 1}


class _Pages(FileIngestDriver):
    """One page of ten rows from each file."""

    def setup(self):
        super().setup()
        self.declare("flow")

    def read(self, path, cursor):
        if cursor:
            return FileBatch(None, cursor)
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        return FileBatch(pl.DataFrame({
            "ts": [start + timedelta(seconds=i) for i in range(10)],
            "stream_name": ["flow"] * 10, "value": [1.0] * 10}), 1)


def _paced_driver(tmp_path, files, status):
    """A driver over ``files`` files whose engine answers with ``status(accepted)``,
    and the number of unpublished rows as each file was sent."""
    for i in range(files):
        (tmp_path / f"{i:02}.csv").touch()
    driver = make_driver(_Pages, tmp_path, source_id="files", watch_dir=str(tmp_path), glob="*.csv")
    accepted, ahead = [0], []

    def insert(source, table, **options):
        accepted[0] += 1
        ahead.append(sum(rows for _, rows in driver._ahead))
        return {"ok": True, "rows_inserted": len(table), "receipts": [{"sequence": accepted[0]}]}

    driver.aq.insert_timeseries_arrow.side_effect = insert
    driver.aq.engine_status.side_effect = lambda: {"fault": None, **status(accepted[0])}
    return driver, ahead


def test_a_file_driver_does_not_run_ahead_of_publication(tmp_path, monkeypatch):
    monkeypatch.setattr(driver_module, "MAX_ROWS_AHEAD", 25)
    monkeypatch.setattr(driver_module, "_PACE_INTERVAL_S", 0)
    published = [0]

    def status(accepted):
        # One request publishes for every few times the driver asks.
        published[0] = min(accepted, published[0] + 0.25)
        return {"applied": int(published[0])}

    driver, ahead = _paced_driver(tmp_path, 12, status)
    driver.tick()
    assert ahead == [0, 10, 20] + [20] * 9
    assert len(driver.state.get("cursors")) == 12


def test_small_files_are_sent_without_asking_for_progress(tmp_path):
    driver, ahead = _paced_driver(tmp_path, 12, lambda accepted: {"applied": 0})
    driver.tick()
    assert len(ahead) == 12
    driver.aq.engine_status.assert_not_called()


def test_a_backlog_defers_sealing_until_a_quiet_tick(tmp_path, monkeypatch):
    monkeypatch.setattr(driver_module, "BACKLOG_ROWS", 30)
    monkeypatch.setattr(driver_module, "_PACE_INTERVAL_S", 0)
    applied = [0]
    driver, _ = _paced_driver(tmp_path, 5, lambda accepted: {"applied": applied[0]})
    driver.tick()
    # From the page that made it a backlog, before sending it, and renewed since.
    calls = [name for name, *_ in driver.aq.method_calls if name in {"insert_timeseries_arrow", "hold_file_import"}]
    assert calls == ["insert_timeseries_arrow"] * 2 + ["hold_file_import", "insert_timeseries_arrow"] * 3
    driver.aq.release_file_import.assert_not_called()

    # The last readings must publish first: later ones would rewrite the seal.
    monkeypatch.setattr(driver_module, "DRIVER_CAPACITY_RETRY_S", 0)
    with pytest.raises(RuntimeError, match="not keeping up"):
        driver.tick()
    driver.aq.release_file_import.assert_not_called()
    applied[0] = 5
    driver.tick()
    driver.tick()
    holder = driver.aq.hold_file_import.call_args.args[0]
    driver.aq.release_file_import.assert_called_once_with(holder)


def test_small_ticks_never_defer_sealing(tmp_path, monkeypatch):
    monkeypatch.setattr(driver_module, "BACKLOG_ROWS", 30)
    driver, _ = _paced_driver(tmp_path, 2, lambda accepted: {"applied": accepted})
    driver.tick()
    for name in ("new1.csv", "new2.csv"):
        (tmp_path / name).touch()
        driver.tick()
    driver.aq.hold_file_import.assert_not_called()
    driver.aq.release_file_import.assert_not_called()


def test_an_import_goes_on_when_the_server_cannot_defer_sealing(tmp_path, monkeypatch):
    monkeypatch.setattr(driver_module, "BACKLOG_ROWS", 10)
    driver, _ = _paced_driver(tmp_path, 3, lambda accepted: {"applied": accepted})
    driver.aq.hold_file_import.side_effect = RuntimeError("404")
    driver.tick()
    driver.tick()
    assert len(driver.state.get("cursors")) == 3
    driver.aq.release_file_import.assert_not_called()


@pytest.mark.parametrize("fault, reason", [("disk full", "disk full"), (None, "not keeping up")])
def test_a_file_driver_stops_sending_while_nothing_publishes(tmp_path, monkeypatch, fault, reason):
    """The files are still there, and copying them all into the inbox would fill the disk."""
    monkeypatch.setattr(driver_module, "MAX_ROWS_AHEAD", 25)
    monkeypatch.setattr(driver_module, "DRIVER_CAPACITY_RETRY_S", 0)
    applied = [0]
    driver, ahead = _paced_driver(tmp_path, 7, lambda accepted: {"applied": applied[0], "fault": fault})
    for _ in range(3):
        with pytest.raises(RuntimeError, match=reason):
            driver.tick()
    assert ahead == [0, 10, 20] and len(driver.state.get("cursors")) == 3
    # Once publication catches up, the page read before is sent first.
    applied[0] = 100
    ids = [call.kwargs["request_id"] for call in driver.aq.insert_timeseries_arrow.call_args_list]
    waiting = driver._unsent[str(tmp_path / "03.csv")][3]
    driver.tick()
    assert len(driver.state.get("cursors")) == 7
    sent = [call.kwargs["request_id"] for call in driver.aq.insert_timeseries_arrow.call_args_list]
    assert sent[:4] == [*ids, waiting] and len(sent) == 7


def test_poll_retries_unacknowledged_frame_before_sampling_again(tmp_path):
    driver = make_driver(CollectDriver, tmp_path)
    driver.collect = MagicMock(side_effect=[driver.collect(), None])
    reply = {"ok": True, "rows_inserted": 1, "receipts": [{"sequence": 1}]}
    driver.aq.insert_timeseries_arrow.side_effect = [ConnectionError(), ConnectionError(), reply]
    for _ in range(2):
        with pytest.raises(ConnectionError):
            driver.tick()
    driver.collect.assert_called_once()
    driver.tick()
    calls = driver.aq.insert_timeseries_arrow.call_args_list
    assert len(calls) == 3 and len({c.kwargs["request_id"] for c in calls}) == 1
    assert driver.collect.call_count == 2
    assert driver.health()["activity"]["last_rows"] == 1

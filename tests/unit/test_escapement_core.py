"""Exercise Escapement through Acquirium's storage and Arrow read interfaces."""

from datetime import datetime, timezone

import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from escapement import NotFound, Refused

from acquirium.core import Core, LABELLED_SCHEMA, SCHEMA, _history
from acquirium.internals.timestamps import time_ns, times_ns
from tests.epoch_helpers import plan, readings, value


def frame(times, values, stream="urn:sensor"):
    """Build an ingest frame with UTC nanosecond timestamps and mixed readings."""
    return pl.DataFrame(
        {
            "stream_uri": [stream] * len(times),
            "ts": pl.Series(times, dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
            "value": pl.Series(values, dtype=pl.Object),
        }
    )


@pytest.fixture
def core(tmp_path):
    owner = Core(tmp_path / "core")
    try:
        yield owner
    finally:
        owner.close()


@pytest.fixture
def epoch_core(tmp_path):
    owner = Core(tmp_path / "epoch", module_paths=[str(tmp_path)], batch_rows=2)
    try:
        yield owner
    finally:
        owner.close()


def test_epoch_arrow_transport_preserves_selected_limits_and_pinned_reads(epoch_core):
    core = epoch_core
    # Open a paged read before replacing the stream. Its limit applies to numeric rows.
    old = core.wait(core.ingest("gateway", "initial", frame([1001, 2002, 3003], [1, "Bad", 3])).receipt)
    pages = core.batches("urn:sensor", order="desc", limit=2, batch_size=1)
    latest = core.wait(core.ingest(
        "gateway", "replace", frame([1001], [99]), replace=["urn:sensor"]
    ).receipt)

    # Collect after the replacement and verify the read still sees the old epoch.
    batches = list(pages)
    assert [batch.num_rows for batch in batches] == [1, 1]
    table = pa.Table.from_batches(batches)
    assert table.schema == SCHEMA
    assert table["ts"].cast(pa.int64()).to_pylist() == [3003, 1001]
    assert table["value"].to_pylist() == [3, 1]
    historical = pa.Table.from_batches(list(core.batches("urn:sensor", snapshot=core.engine.snapshot(old.epoch))))
    assert historical["value"].to_pylist() == [1, 3]
    assert next(core.batches("urn:sensor", mode="text", snapshot=core.engine.snapshot(old.epoch)))["value"].to_pylist() == ["Bad"]
    assert next(core.batches("urn:sensor", snapshot=core.engine.snapshot(latest.epoch)))["value"].to_pylist() == [99]
    # Metadata counts both value kinds at the same historical epoch.
    assert core.info(["urn:none", "urn:sensor"], snapshot=old) == {
        "urn:none": {"row_count": 0, "earliest": None, "latest": None},
        "urn:sensor": {
            "row_count": 3,
            "earliest": "1970-01-01T00:00:00.000001001+00:00",
            "latest": "1970-01-01T00:00:00.000003003+00:00",
        },
    }
    assert next(core.batches("urn:none")).num_rows == 0
    with pytest.raises(NotFound):
        core.engine.snapshot(latest.epoch + 1)


def test_epoch_arrow_transport_repairs_and_follows_versions(epoch_core, tmp_path):
    core = epoch_core
    # Deploy a pass-through calculation so each derived change follows a source reading.
    module = tmp_path / "passthrough.py"
    module.write_text(
        'def calculate(frame, context):\n'
        '    return {"out": frame.select("time", "value", "text")}\n',
        encoding="utf-8",
    )
    # Finish the initial build so the next live pass can publish derived versions.
    core.wait(core.engine.activate("application", plan(module)), built=True)
    old = core.wait(core.ingest("gateway", "initial", frame([1001, 2002], [10, 20])).receipt)
    assert next(core.batches("urn:derived"))["value"].to_pylist() == [10, 20]

    # Delete one timestamp and correct the other twice in the same request.
    correction = frame([2002, 1001, 1001], [None, 15, 30]).with_columns(
        pl.Series("operation", ["delete", "upsert", "upsert"])
    )
    receipt = core.ingest("gateway", "correction", correction).receipt
    latest = core.wait(receipt)
    assert core.ingest("gateway", "correction", correction[[2, 0]]).receipt == receipt
    assert next(core.batches("urn:derived"))["value"].to_pylist() == [30]
    pinned = core.engine.snapshot()
    frontier = pinned.epoch
    reader = pa.RecordBatchReader.from_stream(pinned.versions(["urn:derived"], after=old.epoch))
    core.wait(core.clear("gateway", "clear", ["urn:sensor"]))
    assert next(core.batches("urn:derived")).num_rows == 0
    assert frontier == latest.epoch
    with reader:
        table = reader.read_all()
    assert table["number"].to_pylist() == [10, 30, 20]
    assert table["until"].to_pylist() == [latest.epoch, None, latest.epoch]


def test_old_measurements_survive_version_cleanup_and_restart(tmp_path):
    from contextlib import closing

    store = tmp_path / "history"
    for key in ("retention", "history_epochs"):
        with pytest.raises(ValueError, match=key):
            Core(store, **{key: 1})
    assert not store.exists()
    with closing(Core(store)) as core:
        first = core.wait(core.ingest("gateway", "first", frame([1, 1001], [99, 1])).receipt).epoch
        core.wait(core.ingest("gateway", "latest", frame([1001], [2])).receipt)
        assert value(core.engine.snapshot(first), "urn:sensor", 1001) == 1
        core.engine.flush()
        # Advance cleanup without waiting for the engine's age cutoff.
        floor = core.engine.prune(core.engine.status()["published"])
        assert floor == core.engine.status()["evaluated"] > first
    with closing(Core(store)) as core:
        with pytest.raises(Refused, match="retention"):
            core.engine.snapshot(first)
        with pytest.raises(Refused, match="retention"):
            core.engine.snapshot().versions(after=first)
        assert core.engine.snapshot(floor).epoch == floor
        with pa.RecordBatchReader.from_stream(core.engine.snapshot().versions(after=floor)) as reader:
            assert reader.read_all().num_rows == 0
        assert value(core.engine.snapshot(), "urn:sensor", 1) == 99
        assert value(core.engine.snapshot(), "urn:sensor", 1001) == 2
        with pa.RecordBatchReader.from_stream(core.engine.snapshot().versions()) as reader:
            assert reader.read_all()["number"].to_pylist() == [99, 2]


def test_pages_preserve_nanoseconds_and_return_more_than_ten_thousand(core):
    # Publish more readings than one ingest request can carry.
    core.wait(core.ingest("gateway", "a", frame(list(range(10_000)), [1] * 10_000)).receipt)
    core.wait(core.ingest("gateway", "b", frame(list(range(10_000, 10_007)), [2] * 7)).receipt)
    batches = list(core.batches("urn:sensor", batch_size=307))
    table = pa.Table.from_batches(batches)
    assert table.schema == SCHEMA
    assert table.num_rows == 10_007
    assert table["ts"].cast(pa.int64()).to_pylist() == list(range(10_007))
    # A descending read honors both the half-open time range and the row limit.
    descending = pa.Table.from_batches(
        list(
            core.batches(
                "urn:sensor", start=7, end=1003, limit=400, order="desc", batch_size=91
            )
        )
    )
    assert descending["ts"].cast(pa.int64()).to_pylist() == list(range(1002, 602, -1))
    assert core.info(["urn:sensor"])["urn:sensor"]["row_count"] == 10_007


def test_values_are_stored_as_their_stream_kind(core):
    values = [20, "21.5", "Bad", True, None, "", float("nan"), float("inf")]
    numeric = frame(list(range(len(values))), values).with_columns(
        pl.lit("numeric").alias("value_kind")
    )
    text_values = [20, "21.5", None, "", "  ", float("nan"), float("inf")]
    text = frame(list(range(len(text_values))), text_values, stream="urn:status").with_columns(
        pl.lit("text").alias("value_kind")
    )
    snapshot = core.wait(core.ingest("gateway", "kinds", pl.concat([numeric, text])).receipt)
    # Numbers (and numeric strings) are numbers on a numeric stream, anything
    # else is kept as text, and rows with no reading are dropped on either kind.
    assert readings(snapshot, "urn:sensor") == [20, 21.5, "Bad", 1.0]
    assert readings(snapshot, "urn:status") == ["20", "21.5"]
    read = lambda mode: pa.Table.from_batches(list(core.batches("urn:sensor", mode=mode)))
    assert read("numeric")["value"].to_pylist() == [20, 21.5, 1.0]
    assert read("text")["value"].to_pylist() == ["Bad"]
    assert read("coalesce")["value"].to_pylist() == ["20.0", "21.5", "Bad", "1.0"]
    assert read("text").schema.field("value").type == pa.string()
    typed = read("typed")
    assert typed.schema == LABELLED_SCHEMA
    assert typed["number"].to_pylist() == [20, 21.5, None, 1.0]
    assert typed["text"].to_pylist() == [None, None, "Bad", None]
    assert pa.Table.from_batches(list(core.batches("urn:none", mode="text"))).num_rows == 0


def test_labelled_reads_give_each_label_its_own_read(core):
    mixed = frame([1, 2, 3, 4], [1, "Bad", 3, 4]).with_columns(pl.lit("numeric").alias("value_kind"))
    status = frame([2, 5], ["ON", "OFF"], stream="urn:status").with_columns(pl.lit("text").alias("value_kind"))
    snapshot = core.wait(core.ingest("gateway", "kinds", pl.concat([mixed, status])).receipt)
    reads = {
        "urn:point:flow": ("urn:sensor", "numeric"),
        # A second label for the same stream and mode repeats its rows.
        "urn:sensor": ("urn:sensor", "numeric"),
        "urn:point:faults": ("urn:sensor", "text"),
        "urn:status": ("urn:status", "coalesce"),
        "urn:never-written": ("urn:none", "numeric"),
    }
    options = dict(start=2, limit=2, order="desc", snapshot=snapshot)
    batches = list(core.labelled_batches(reads, batch_size=1, **options))
    assert {batch.num_rows for batch in batches} == {1}
    table = pa.Table.from_batches(batches)
    assert table.schema == LABELLED_SCHEMA

    def rows(label):
        mine = table.filter(pc.equal(table["uri"], label))
        return list(zip(mine["ts"].cast(pa.int64()).to_pylist(), mine["number"].to_pylist(),
                        mine["text"].to_pylist()))

    # Each label's rows are the ones a single-stream read in its mode gives.
    for label, (stream, mode) in reads.items():
        alone = pa.Table.from_batches(list(core.batches(stream, mode=mode, **options)))
        values = alone["value"].to_pylist()
        expected = [(t, v, None) if mode == "numeric" else (t, None, v)
                    for t, v in zip(alone["ts"].cast(pa.int64()).to_pylist(), values)]
        assert rows(label) == expected, label
    assert rows("urn:point:flow") == [(4, 4.0, None), (3, 3.0, None)]
    assert rows("urn:point:faults") == [(2, None, "Bad")]
    assert rows("urn:status") == [(5, None, "OFF"), (2, None, "ON")]
    assert rows("urn:never-written") == []

    empty = list(core.labelled_batches({"urn:none": ("urn:none", "text")}))
    assert [batch.num_rows for batch in empty] == [0]
    assert empty[0].schema == LABELLED_SCHEMA
    with pytest.raises(ValueError, match="mode must be"):
        core.labelled_batches({"urn:sensor": ("urn:sensor", "default")})


@pytest.mark.parametrize("newest_first", [False, True])
@pytest.mark.parametrize("sizes", [(1, 1, 1), (2, 3, 1), (5, 2, 9), (99, 99, 99)])
def test_a_history_does_not_depend_on_where_the_pages_of_its_streams_end(sizes, newest_first):
    # The first two streams alternate and share the times 4 and 7. The third starts after a gap.
    streams = {"a": [1, 2, 4, 5, 7, 11], "b": [3, 4, 6, 7, 8], "c": [20, 21, 22]}

    class Pages:
        """A snapshot that serves each stream in pages of its own size."""

        def read(self, names, *, limit, newest_first):
            (name,) = names
            rows = pa.table({"stream": pa.array([name] * len(streams[name])).dictionary_encode(),
                             "time": pa.array(streams[name], pa.timestamp("ns", "UTC"))})
            rows = rows[::-1] if newest_first else rows
            size = sizes[list(streams).index(name)]
            return pa.RecordBatchReader.from_batches(rows.schema, rows[:limit].combine_chunks().to_batches(size))

    # The first stream that has a time gives the reading for it.
    first = {time: name for name in reversed(streams) for time in streams[name]}
    expected = sorted(first.items(), reverse=newest_first)
    for limit in (None, 1, 4, 100):
        batches = list(_history(Pages(), list(streams), limit=limit, newest_first=newest_first))
        rows = [(time.value, name.as_py()) for batch in batches for time, name in zip(batch["time"], batch["stream"])]
        assert rows == expected[:limit]


@pytest.mark.parametrize("explicit_operations", [
    pytest.param(False, id="interleaved-upserts"),
    pytest.param(True, id="mixed-upserts-and-deletes"),
])
def test_ingest_keeps_the_last_effective_operation_and_retries_the_same_result(core, explicit_operations):
    if explicit_operations:
        # Seed each timestamp so deleting it and ignoring a null upsert have distinct effects.
        cases = [
            (["upsert", "delete"], [10, None], None),
            (["delete", "upsert"], [None, 20], 20),
            (["delete", "upsert", "delete"], [None, 20, None], None),
            (["upsert", "delete", "upsert"], [10, None, 30], 30),
            (["upsert", "upsert"], [10, None], 10),
            (["delete", "upsert"], [None, None], None),
        ]
        times = list(range(1, len(cases) + 1))
        core.wait(core.ingest("gateway", "seed", frame(times, [5] * len(times))).receipt)
        rows = pl.concat([
            frame([ts] * len(ops), values).with_columns(pl.Series("operation", ops))
            for ts, (ops, values, _) in zip(times, cases)
        ])
        expected = [outcome for _, _, outcome in cases]
        retry = frame(times, expected).with_columns(
            pl.Series("operation", ["delete" if outcome is None else "upsert" for outcome in expected])
        )
    else:
        # Omitting the operation column also keeps the last upsert for each timestamp.
        times, expected = [1001, 2002], [30, 20]
        rows = frame([1001, 2002, 1001], [10, 20, 30])
        retry = frame(times, expected)

    result = core.ingest("gateway", "batch", rows)
    snapshot = core.wait(result.receipt)
    assert [value(snapshot, "urn:sensor", ts) for ts in times] == expected
    # Replaying the surviving operations in reverse order returns the original result.
    assert core.ingest("gateway", "batch", retry.reverse()) == result


def test_fixed_buckets_repair_complete_groups_and_clear_downstream(epoch_core, tmp_path):
    core = epoch_core
    # Average each fixed bucket, then pass each average to a pointwise consumer.
    module = tmp_path / "mean.py"
    module.write_text(
        'import polars as pl\n'
        'def calculate(frame, ctx):\n'
        '    return {"out": frame.select(pl.lit(ctx["anchor_ns"]).cast(pl.Datetime("ns", "UTC")).alias("time"), pl.col("value").mean()).drop_nulls("value")}\n',
        encoding="utf-8",
    )
    first = plan(module, name="bucket", output="urn:bucket", width=1000)
    second = plan(module, name="child", source="urn:bucket", output="urn:child")
    # Both operators must finish building before we test live bucket repairs.
    activation = core.engine.activate("deploy-buckets", {key: first[key] + second[key] for key in first})
    core.wait(activation, built=True)
    snapshot = core.wait(
        core.ingest(
            "gateway",
            "initial-buckets",
            frame([-1500, -1, 0, 999, 1000], [10, 20, 30, 40, 50]),
        ).receipt
    )
    assert value(snapshot, "urn:bucket", -2000) == 10
    assert value(snapshot, "urn:bucket", -1000) == 20
    assert value(snapshot, "urn:child", 0) == 35
    assert value(snapshot, "urn:child", 1000) == 50
    # A correction repairs its bucket and the downstream output at that timestamp.
    snapshot = core.wait(core.ingest("gateway", "late", frame([999], [70])).receipt)
    assert value(snapshot, "urn:child", 0) == 50
    # Clearing the bucket retracts its own result and the corresponding child result.
    deletion = frame([0, 999], [None, None]).with_columns(
        pl.lit("delete").alias("operation")
    )
    snapshot = core.wait(core.ingest("gateway", "clear-bucket", deletion).receipt)
    assert value(snapshot, "urn:bucket", 0) is None
    assert value(snapshot, "urn:child", 0) is None
    assert value(snapshot, "urn:child", 1000) == 50


def test_timestamp_inputs_assume_utc_and_preserve_nanoseconds():
    instant = datetime(2026, 1, 1, tzinfo=timezone.utc)
    stamp = time_ns(instant)
    assert time_ns(instant.replace(tzinfo=None)) == stamp
    assert time_ns("2026-01-01") == stamp
    assert time_ns("2026-01-01T00:00:00.000000001") == stamp + 1
    assert time_ns("2026-01-01T01:00:00.000000001+01:00") == stamp + 1
    assert time_ns(pd.Timestamp("2026-01-01T01:00:00.000000001+01:00")) == stamp + 1
    assert time_ns("1677-09-21T00:12:43.145224192Z") == -(2**63)
    assert time_ns("2262-04-11T23:47:16.854775807Z") == 2**63 - 1
    assert time_ns(pd.Timestamp.min) == -(2**63) + 1
    assert time_ns(pd.Timestamp.max) == 2**63 - 1
    for timestamp in ("1677-09-21T00:12:43.145224191Z", "2262-04-11T23:47:16.854775808Z", "2500-01-01"):
        with pytest.raises(ValueError, match="signed UTC nanoseconds"):
            time_ns(timestamp)


@pytest.mark.parametrize("text, expected", [
    ("2026-01-01 10:00", "2026-01-01T10:00:00Z"),
    ("2026-01-01T10:00:05.25", "2026-01-01T10:00:05.25Z"),
    ("2026-01-01T10:00z", "2026-01-01T10:00:00Z"),
    ("2026-01-01 10:00:05+0200", "2026-01-01T08:00:05Z"),
])
def test_timestamp_text_accepts_iso_8601_variants(text, expected):
    assert time_ns(text) == time_ns(datetime.fromisoformat(expected))


@pytest.mark.parametrize("text", [
    "2026/01/01", "01/02/2026 00:00:00", "2026-1-1", " 2026-01-01", "2026-01-01T10",
    "2026-01-01Z", "2026-13-01", "2026-01-01T25:00", "2026-01-01T10:00:05.1234567891", "",
])
def test_timestamp_text_outside_iso_8601_is_rejected(text):
    with pytest.raises(ValueError, match="invalid timestamp"):
        time_ns(text)


def test_batch_timestamps_are_each_valid_on_their_own():
    # Mixed forms parse together, and one bad value rejects the whole batch.
    mixed = ["2026-01-01", "2026-01-01 10:00", "2026-01-01T10:00:05.5-05:30", 7, None,
             datetime(2026, 1, 1), datetime(2026, 1, 1, tzinfo=timezone.utc)]
    assert times_ns(mixed) == [time_ns(value) for value in mixed]
    with pytest.raises(ValueError, match="invalid timestamp '2026/01/02'"):
        times_ns(["2026-01-01", "2026/01/02"])

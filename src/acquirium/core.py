"""One embedded Escapement owner and Arrow transport helpers.

Durable readings, catalog publication, and execution live in Escapement.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from itertools import groupby
from operator import itemgetter
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
from escapement import Engine, Receipt

from acquirium.internals._log import insert_phases
from acquirium.internals.models import MAX_REQUEST_ROWS
from acquirium.internals.timestamps import iso_from_ns, time_ns, times_ns
from acquirium.Storage.values import split_values

SCHEMA = pa.schema(
    [
        ("ts", pa.timestamp("ns", tz="UTC")),
        ("value", pa.float64()),
        ("uri", pa.string()),
    ]
)
# Text and coalesced reads return the value column as strings.
TEXT_SCHEMA = SCHEMA.set(1, pa.field("value", pa.string()))
# Typed and grouped reads keep both value columns, so streams of different
# kinds share one Arrow stream: each row sets ``number`` or ``text``. ``uri``
# is the URI the caller asked for, not the stage it resolved to.
LABELLED_SCHEMA = pa.schema(
    [
        ("ts", pa.timestamp("ns", tz="UTC")),
        ("uri", pa.string()),
        ("number", pa.float64()),
        ("text", pa.string()),
    ]
)


@dataclass(frozen=True)
class IngestResult:
    receipt: Receipt
    rows_inserted: int


def schema(mode: str) -> pa.Schema:
    """Return the single-stream wire schema for a resolved read mode."""
    if mode == "typed":
        return LABELLED_SCHEMA
    return SCHEMA if mode == "numeric" else TEXT_SCHEMA


def _coalesced(numbers, texts) -> pa.Array:
    """Every reading as text. Python's str() keeps numbers as they read
    elsewhere ("20.0", not "20")."""
    return pa.array(
        [str(n) if s is None else s for n, s in zip(numbers.to_pylist(), texts.to_pylist())],
        type=pa.string(),
    )


def _project(rows: pa.RecordBatch, labels: dict[str, list[str]], mode: str, single: bool):
    """Project one engine batch, repeating rows for each requested alias.

    Only ordinary single-stream reads use the original single value column
    and physical URI. Typed reads always use the labelled projection.
    """
    times = rows["time"].cast(SCHEMA.field("ts").type)
    numbers, texts = rows["number"], rows["text"]
    if mode == "coalesce":
        texts = _coalesced(numbers, texts)
    if single and mode != "typed":
        values = numbers if mode == "numeric" else texts
        uris = rows["stream"].cast(pa.string())
        yield pa.RecordBatch.from_arrays([times, values, uris], schema=schema(mode))
        return

    if mode == "coalesce":
        numbers = pa.nulls(rows.num_rows, pa.float64())
    if len(labels) == 1:
        # A single physical stream needs no lookup, even with several aliases.
        for label in next(iter(labels.values())):
            uris = pa.repeat(pa.scalar(label, pa.string()), len(times))
            yield pa.RecordBatch.from_arrays([times, uris, numbers, texts], schema=LABELLED_SCHEMA)
        return

    streams = rows["stream"].cast(pa.string())
    # Pass k gives each stream its k-th label; most reads need one pass.
    for k in range(max(len(names) for names in labels.values())):
        names = {stream: own[k] for stream, own in labels.items() if len(own) > k}
        index = pc.index_in(streams, value_set=pa.array(list(names), pa.string()))
        uris = pc.take(pa.array(list(names.values()), pa.string()), index)
        batch = pa.RecordBatch.from_arrays([times, uris, numbers, texts], schema=LABELLED_SCHEMA)
        if index.null_count:
            # Rows of streams with fewer than k + 1 labels.
            batch = batch.filter(pc.is_valid(index))
        if batch.num_rows:
            yield batch


def frame_batches(frames: dict[str, pl.DataFrame], batch_size: int):
    """Yield frames of ``ts`` and ``value``, or ``number`` and ``text``, as
    ``LABELLED_SCHEMA`` batches, each under its label."""
    # Even an empty result yields a batch, so Arrow readers receive the schema.
    yield pa.RecordBatch.from_pylist([], schema=LABELLED_SCHEMA)
    for label, frame in frames.items():
        if "value" in frame.columns:
            frame = frame.rename({"value": "text" if frame.schema["value"] == pl.String else "number"})
        columns = [pl.col(name) if name in frame.columns else pl.lit(None).alias(name) for name in ("number", "text")]
        for page in frame.iter_slices(batch_size):
            rows = page.select("ts", pl.lit(label).alias("uri"), *columns)
            yield from rows.to_arrow().cast(LABELLED_SCHEMA).to_batches()


def _scan(snapshot, streams, **options):
    """Yield the engine batches of one read."""
    with pa.RecordBatchReader.from_stream(snapshot.read(streams, **options)) as reader:
        yield from reader


def _history(snapshot, streams, *, limit=None, newest_first=False, **options):
    """Yield the readings of several streams in time order, as the engine
    batches of one stream would hold them.

    Where several have a reading at the same time, the one of the first of
    those ``streams`` counts.
    """
    scans = [
        (rows for rows in _scan(snapshot, [stream], limit=limit, newest_first=newest_first, **options) if rows.num_rows)
        for stream in streams
    ]
    until, first, order = (pc.greater_equal, max, "descending") if newest_first else (pc.less_equal, min, "ascending")
    waiting = {i: rows for i, scan in enumerate(scans) if (rows := next(scan, None)) is not None}
    while waiting:
        # Each stream is known until the end of its batch, so all of them are until the first end.
        end = first((rows["time"][-1] for rows in waiting.values()), key=lambda time: time.value)
        parts = []
        for i, rows in list(waiting.items()):
            count = pc.sum(until(rows["time"], end)).as_py()
            parts.append(rows.slice(0, count))
            rows = rows.slice(count) if count < rows.num_rows else next(scans[i], None)
            if rows is None:
                del waiting[i]
            else:
                waiting[i] = rows
        parts = [part for part in parts if part.num_rows]
        merged = parts[0]
        if len(parts) > 1:
            merged = pa.concat_batches(parts)
            # The sort is stable, so equal times keep the order of the streams.
            merged = merged.take(pc.array_sort_indices(merged["time"], order=order))
            times = merged["time"]
            merged = merged.filter(pa.concat_arrays([pa.array([True]), pc.not_equal(times[1:], times[:-1])]))
        if limit is not None:
            merged = merged.slice(0, limit)
            limit -= merged.num_rows
        yield merged
        if limit == 0:
            return


def _by_stream(rows: pa.RecordBatch):
    """Split an engine batch, whose rows are ordered by stream, into one part per stream."""
    streams = rows["stream"]
    runs = pc.run_end_encode(streams.indices)
    start = 0
    for end, index in zip(runs.run_ends.to_pylist(), runs.values.to_pylist()):
        yield streams.dictionary[index].as_py(), rows.slice(start, end - start)
        start = end


def latest_per_key(rows: pl.DataFrame) -> pl.DataFrame:
    """Keep the last row at each ``stream_uri`` and ``ts``, sorted by that key.

    A request that names a key twice stores its final row, as Escapement
    requires each key at most once per write.
    """
    return rows.unique(subset=["stream_uri", "ts"], keep="last").sort(["stream_uri", "ts"])


def arrow_readings(rows: pl.DataFrame):
    """Deduplicate by key and project to Escapement's ``(stream, time, number, text)`` Arrow table."""
    return (
        latest_per_key(rows)
        .select(pl.col("stream_uri").alias("stream"), pl.col("ts").alias("time"), "number", "text")
        .to_arrow()
    )


# The Escapement value filter behind each read mode. A coalesced read keeps
# both kinds and stringifies the numbers in ``_project``.
_VALUES = {"numeric": "number", "text": "text", "coalesce": None, "typed": None}


def _read_range(start, end, limit, order, batch_size):
    if order not in {"asc", "desc"}:
        raise ValueError("order must be asc or desc")
    if limit is not None and (isinstance(limit, bool) or limit < 0):
        raise ValueError("limit must be nonnegative")
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    lo, hi = time_ns(start), time_ns(end)
    if lo is not None and hi is not None and lo > hi:
        raise ValueError("start must not exceed end")
    return lo, hi


class Core:
    """Acquirium's Arrow transport for Escapement."""

    def __init__(self, path: str | Path, **settings):
        """Open the store with Escapement’s default version cleanup."""
        if "history_epochs" in settings or "retention" in settings:
            raise ValueError("Remove history_epochs and retention. Escapement manages old versions automatically.")
        self.engine = Engine.open(path, **settings)

    def ingest(self, source: str, request_id: str, frame: pl.DataFrame, *, replace=()) -> IngestResult:
        """Submit ``stream_uri``, timezone-aware ``ts`` and ``value`` rows, or rows
        with ``operation`` ``"delete"``. Each value is stored as its row's
        ``value_kind`` (numeric when absent; see ``split_values``).

        Each stream in ``replace`` first loses all its readings, in the same
        request, so it holds exactly the rows supplied for it. The result
        includes the receipt and the normalized upsert count."""
        replace = sorted(set(replace))
        if frame.height + len(replace) > MAX_REQUEST_ROWS:
            raise ValueError(f"a request may contain at most {MAX_REQUEST_ROWS:,} rows")
        dtype = frame.schema["ts"]
        if not isinstance(dtype, pl.Datetime) or dtype.time_zone is None:
            raise ValueError("ts must be a timezone-aware datetime column")
        if "operation" not in frame.columns:
            frame = frame.with_columns(pl.lit("upsert").alias("operation"))
        if "value_kind" not in frame.columns:
            frame = frame.with_columns(pl.lit("numeric").alias("value_kind"))
        # Splitting deletes from values must not change which mutation wins
        # when the request addresses the same key more than once.
        frame = frame.select("stream_uri", "ts", "operation", "value", "value_kind")
        deleted = frame["operation"].eq("delete")
        if not deleted.any():
            # split_values keeps row order, so the usual all-upsert request
            # needs no row index to restore it.
            with insert_phases.phase("split values"):
                rows = split_values(frame)
            return self._write_readings(source, request_id, rows, replace)
        frame = frame.with_row_index("_row")
        rows = pl.concat([
            frame.filter(deleted).select(
                "_row", "stream_uri", "ts", "operation",
                pl.lit(None, pl.Float64).alias("number"), pl.lit(None, pl.String).alias("text"),
            ),
            split_values(frame.filter(~deleted).select(
                "_row", "stream_uri", "ts", "operation", "value", "value_kind"
            )),
        ]).sort("_row").drop("_row")
        return self._write_readings(source, request_id, rows, replace)

    def _write_readings(self, source, request_id, rows, replace):
        # A row with neither a number nor text deletes the key.
        with insert_phases.phase("sort"):
            rows = latest_per_key(rows)
            count = rows.height - rows["operation"].eq("delete").sum()
            payload = rows.select(
                pl.col("stream_uri").alias("stream"), pl.col("ts").alias("time"), "number", "text"
            ).to_arrow()
            deletes = [(stream, None, None) for stream in replace]
        with insert_phases.phase("engine write"):
            receipt = self.engine.write(source, request_id, payload, deletes=deletes)
        return IngestResult(receipt, count)

    def clear(self, source: str, request_id: str, streams):
        """Delete every reading of ``streams`` in one request."""
        deletes = [(stream, None, None) for stream in sorted(set(streams))]
        if not deletes:
            raise ValueError("clear needs at least one stream")
        return self.engine.write(source, request_id, deletes=deletes)

    def wait(self, receipt, timeout: float = 30, *, derived=True, built=False):
        """Wait for live evaluation by default. Use derived=False for the source
        publication epoch, or built=True to also wait for outstanding builds.
        Inspect failures on the returned snapshot before trusting a derived value.
        """
        return self.engine.snapshot(after=receipt, timeout=timeout, derived=derived, built=built)

    def wait_for(self, sequence: int, timeout: float = 30, *, derived=True, built=False):
        """Wait until request ``sequence`` is evaluated (or just published with derived=False). Sequence 0 names the
        empty store, which epoch 0 already holds."""
        if sequence == 0:
            return self.engine.snapshot()
        return self.wait(Receipt(sequence), timeout=timeout, derived=derived, built=built)

    def epochs_of(self, sequences):
        """The epoch that published each sequence; 0 for sequence 0."""
        sequences = list(sequences)
        requests = [sequence for sequence in sequences if sequence]
        epochs = iter(self.engine.epochs_of([Receipt(sequence) for sequence in requests]))
        return [next(epochs) if sequence else 0 for sequence in sequences]

    def failures(self, snapshot, streams=None):
        """The described streams whose maintenance is behind at ``snapshot``."""
        return [item for item in snapshot.describe(streams) if item["behind"] is not None]

    def batches(
        self,
        stream: str,
        *,
        start=None,
        end=None,
        limit=None,
        order="asc",
        batch_size=10_000,
        mode="numeric",
        snapshot=None,
    ):
        """Stream a half-open time range from ``snapshot``, or the latest one.

        The row limit applies after value-mode filtering. Even an empty
        result yields a batch so Arrow readers receive the requested schema.
        """
        return self._pages({stream: (stream, mode)}, start=start, end=end, limit=limit, order=order,
                           batch_size=batch_size, snapshot=snapshot, single=True)

    def labelled_batches(
        self,
        reads,
        *,
        start=None,
        end=None,
        limit=None,
        order="asc",
        batch_size=10_000,
        snapshot=None,
    ):
        """Stream one half-open time range of several streams from
        ``snapshot``, or the latest one, as ``LABELLED_SCHEMA`` batches.

        ``reads`` maps each label, the URI a caller asked for, to the
        ``(stream, mode)`` it reads. A tuple of streams is read as one
        history: see ``_history``. ``limit`` and ``order`` apply to each
        label on its own, so a label gets the rows ``batches`` would give it.
        A label's rows arrive in that order, though the batches of different
        labels may interleave. Even an empty result yields a batch.
        """
        return self._pages(reads, start=start, end=end, limit=limit,
                           order=order, batch_size=batch_size, snapshot=snapshot)

    def stream_pages(self, reads, *, start=None, end=None, snapshot):
        """Yield each label of ``reads`` with the pages of its readings, one
        label after the other.

        ``reads`` is as in ``labelled_batches``, without coalesced reads. A page is
        a frame of ``ts`` and ``value``, oldest first. Typed reads have ``number`` and
        ``text`` in place of ``value``. As with ``itertools.groupby``, use the pages of
        a label before asking for the next one. A label without readings is left out.
        """
        lo, hi = _read_range(start, end, None, "asc", 1)
        # One scan per value mode. A stream with several labels is scanned once for each.
        scans: list[tuple[str, dict[str, str]]] = []
        histories = {}
        for label, (stream, mode) in reads.items():
            if isinstance(stream, tuple):
                histories[label] = stream, mode
                continue
            labels = next((labels for scanned, labels in scans if scanned == mode and stream not in labels), None)
            if labels is None:
                labels = {}
                scans.append((mode, labels))
            labels[stream] = label

        def page(rows, mode):
            values = {"number": "number", "text": "text"} if mode == "typed" else {"value": _VALUES[mode]}
            return pl.DataFrame({"ts": pl.from_arrow(rows["time"])}
                                | {name: pl.from_arrow(rows[column]) for name, column in values.items()})

        for mode, labels in scans:
            batches = _scan(snapshot, list(labels), start=lo, end=hi, values=_VALUES[mode])
            parts = (part for rows in batches for part in _by_stream(rows))
            for stream, group in groupby(parts, key=itemgetter(0)):
                yield labels[stream], (page(rows, mode) for _, rows in group)
        for label, (streams, mode) in histories.items():
            batches = _history(snapshot, streams, start=lo, end=hi, values=_VALUES[mode])
            yield label, (page(rows, mode) for rows in batches)

    def _pages(self, reads, *, start, end, limit, order, batch_size, snapshot, single=False):
        """Validate before streaming, then filter before each per-stream limit."""
        lo, hi = _read_range(start, end, limit, order, batch_size)
        result_schema = schema(next(iter(reads.values()))[1]) if single else LABELLED_SCHEMA
        # One scan per value mode: Escapement filters by kind before the limit, so each
        # stream gives exactly the rows its mode selects. A history has scans of its own.
        groups: dict[str, dict[str, list[str]]] = {}
        histories = []
        for label, (stream, mode) in reads.items():
            if mode not in _VALUES:
                raise ValueError("mode must be numeric, text, coalesce or typed")
            if isinstance(stream, tuple):
                histories.append((mode, {stream: [label]}))
            else:
                groups.setdefault(mode, {}).setdefault(stream, []).append(label)
        if snapshot is None:
            snapshot = self.engine.snapshot()

        def pages():
            found = False
            options = dict(start=lo, end=hi, limit=limit, newest_first=order == "desc")
            scans = [(mode, labels, _scan(snapshot, list(labels), values=_VALUES[mode], **options))
                     for mode, labels in groups.items()]
            scans += [(mode, labels, _history(snapshot, *labels, values=_VALUES[mode], **options))
                      for mode, labels in histories]
            for mode, labels, batches in scans:
                for rows in batches:
                    for batch in _project(rows, labels, mode, single):
                        for offset in range(0, batch.num_rows, batch_size):
                            found = True
                            yield batch.slice(offset, batch_size)
            if not found:
                yield pa.RecordBatch.from_pylist([], schema=result_schema)

        return pages()

    def info(self, streams, *, snapshot=None):
        """Read the count and time bounds at one epoch."""
        snapshot = self.engine.snapshot() if snapshot is None else snapshot
        streams = list(dict.fromkeys(streams))
        # A stream never written, or written but empty, has no extent row.
        bounds = {row["stream"]: row for row in snapshot.extent(streams)}
        result = {}
        for stream in streams:
            row = bounds.get(stream, {})
            result[stream] = dict(
                row_count=row.get("count", 0),
                earliest=iso_from_ns(row.get("first")),
                latest=iso_from_ns(row.get("last")),
            )
        return result

    def close(self, *, drain=True, timeout: float | None = None) -> bool:
        """Stop the engine, draining pending requests unless ``drain`` is false.

        Returns false if it is still stopping after ``timeout`` seconds; a
        later call waits on that same stop. A submission racing the close is
        either admitted and drained, or raises ``Closed``.
        """
        return self.engine.close(drain=drain, timeout=timeout)

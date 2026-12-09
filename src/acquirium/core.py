"""One embedded Escapement owner and Arrow transport helpers.

Durable readings, catalog publication, and execution live in Escapement.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
from escapement import Engine, Receipt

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
# A read of several streams keeps both value columns, so streams of different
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
    return SCHEMA if mode == "numeric" else TEXT_SCHEMA


def _coalesced(numbers, texts) -> pa.Array:
    """Every reading as text. Python's str() keeps numbers as they read
    elsewhere ("20.0", not "20")."""
    return pa.array(
        [str(n) if s is None else s for n, s in zip(numbers.to_pylist(), texts.to_pylist())],
        type=pa.string(),
    )


def _selected(times, values, texts, mode: str, stream: str) -> pa.RecordBatch:
    """Reshape an Escapement batch into a read in ``mode``. The engine has
    already kept only numbers or only text (see ``_VALUES``); "coalesce"
    returns every reading as text."""
    if mode == "coalesce":
        values = _coalesced(values, texts)
    elif mode == "text":
        values = texts
    return pa.RecordBatch.from_arrays(
        [
            times.cast(SCHEMA.field("ts").type),
            values,
            pa.repeat(pa.scalar(stream, pa.string()), len(times)),
        ],
        schema=schema(mode),
    )


def _labelled(rows: pa.RecordBatch, labels: dict[str, list[str]], mode: str):
    """Yield an Escapement batch as ``LABELLED_SCHEMA`` batches, its rows
    under each label of their stream.

    ``labels`` maps each stream of the read to the labels that resolved to
    it. A stream with several labels repeats its rows under each, so every
    label gets the rows it would get read alone.
    """
    streams = rows["stream"].cast(pa.string())
    numbers, texts = rows["number"], rows["text"]
    if mode == "coalesce":
        numbers, texts = pa.nulls(rows.num_rows, pa.float64()), _coalesced(numbers, texts)
    times = rows["time"].cast(LABELLED_SCHEMA.field("ts").type)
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
# both kinds and stringifies the numbers in ``_selected``.
_VALUES = {"numeric": "number", "text": "text", "coalesce": None}


def _read_range(start, end, limit, order, batch_size, mode):
    if mode not in {"numeric", "text", "coalesce"}:
        raise ValueError("mode must be numeric, text or coalesce")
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

    def __init__(self, path: str | Path, *, history_epochs: int | None = None, **settings):
        # Escapement prunes to the last ``history_epochs`` published epochs
        # after each publication, never past a pinned snapshot or open read.
        self.engine = Engine.open(path, history_epochs=history_epochs, **settings)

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
            return self._write_readings(source, request_id, split_values(frame), replace)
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
        rows = latest_per_key(rows)
        count = rows.height - rows["operation"].eq("delete").sum()
        payload = rows.select(
            pl.col("stream_uri").alias("stream"), pl.col("ts").alias("time"), "number", "text"
        ).to_arrow()
        deletes = [(stream, None, None) for stream in replace]
        receipt = self.engine.write(source, request_id, payload, deletes=deletes)
        return IngestResult(receipt, count)

    def clear(self, source: str, request_id: str, streams):
        """Delete every reading of ``streams`` in one request."""
        deletes = [(stream, None, None) for stream in sorted(set(streams))]
        if not deletes:
            raise ValueError("clear needs at least one stream")
        return self.engine.write(source, request_id, deletes=deletes)

    def wait(self, receipt, timeout: float = 30):
        """Return the snapshot that publishes the accepted request."""
        return self.engine.snapshot(after=receipt, timeout=timeout)

    def wait_for(self, sequence: int, timeout: float = 30):
        """Wait until request ``sequence`` is published. Sequence 0 names the
        empty store, which epoch 0 already holds."""
        if sequence == 0:
            return self.engine.snapshot()
        return self.wait(Receipt(sequence), timeout=timeout)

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
        lo, hi = _read_range(start, end, limit, order, batch_size, mode)
        if snapshot is None:
            snapshot = self.engine.snapshot()

        def pages():
            # Escapement filters by value kind before the limit, so one read
            # returns exactly the rows this mode selects.
            data = snapshot.read([stream], start=lo, end=hi, limit=limit,
                                 newest_first=order == "desc", values=_VALUES[mode])
            found = False
            with pa.RecordBatchReader.from_stream(data) as reader:
                for rows in reader:
                    batch = _selected(rows["time"], rows["number"], rows["text"], mode, stream)
                    for offset in range(0, batch.num_rows, batch_size):
                        found = True
                        yield batch.slice(offset, batch_size)
            if not found:
                yield pa.RecordBatch.from_pylist([], schema=schema(mode))

        return pages()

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
        ``(stream, mode)`` it reads. ``limit`` and ``order`` apply to each
        label on its own, so a label gets the rows ``batches`` would give it.
        A label's rows arrive in that order, though the batches of different
        labels may interleave. Even an empty result yields a batch.
        """
        lo, hi = _read_range(start, end, limit, order, batch_size, "numeric")
        groups: dict[str, dict[str, list[str]]] = {}
        for label, (stream, mode) in reads.items():
            if mode not in _VALUES:
                raise ValueError("mode must be numeric, text or coalesce")
            groups.setdefault(mode, {}).setdefault(stream, []).append(label)
        if snapshot is None:
            snapshot = self.engine.snapshot()

        def pages():
            found = False
            # One scan per value mode, at most three: Escapement filters by
            # kind before the limit, so each stream gives exactly the rows its
            # mode selects.
            for mode, labels in groups.items():
                data = snapshot.read(list(labels), start=lo, end=hi, limit=limit,
                                     newest_first=order == "desc", values=_VALUES[mode])
                with pa.RecordBatchReader.from_stream(data) as reader:
                    for rows in reader:
                        for batch in _labelled(rows, labels, mode):
                            for offset in range(0, batch.num_rows, batch_size):
                                found = True
                                yield batch.slice(offset, batch_size)
            if not found:
                yield pa.RecordBatch.from_pylist([], schema=LABELLED_SCHEMA)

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

    def changes(self, *, after=0, skip=0, limit=1000):
        """Page signed changes published after epoch ``after``, skipping the
        first ``skip`` changes of epoch ``after + 1``."""
        if any(type(value) is not int or not 0 <= value < 2**64 for value in (after, skip)):
            raise ValueError("after and skip must be unsigned 64-bit integers")
        if type(limit) is not int or not 1 <= limit <= 10_000:
            raise ValueError("limit must be between 1 and 10,000")
        snapshot = self.engine.snapshot()
        frontier = snapshot.epoch
        if after > frontier:
            raise ValueError("cursor must refer to published history")
        feed = snapshot.changes(after, skip=skip, limit=limit + 1)
        with pa.RecordBatchReader.from_stream(feed) as reader:
            table = reader.read_all()
        columns = {name: table[name].to_pylist() for name in
                   ("stream", "number", "text", "since", "epoch", "ordinal", "weight")}
        columns["time"] = table["time"].cast(pa.int64()).to_pylist()
        page = [
            {
                "epoch": row["epoch"], "ordinal": row["ordinal"], "weight": row["weight"],
                "row": {
                    "key": {"stream": row["stream"], "time": row["time"]},
                    "data": {"value": row["text"] if row["number"] is None else row["number"]},
                    "revision": row["since"],
                },
            }
            for row in (dict(zip(columns, values)) for values in zip(*columns.values()))
        ]
        # One change past the page tells whether the last epoch on the page is complete.
        if len(page) <= limit:
            complete = frontier
            cursor = {"after": frontier, "skip": 0}
        else:
            overflow = page.pop()
            complete = overflow["epoch"] - 1
            cursor = (
                {"after": complete, "skip": 0}
                if overflow["epoch"] > page[-1]["epoch"]
                else {"after": complete, "skip": page[-1]["ordinal"] + 1}
            )
        return {
            "changes": page, "cursor": cursor,
            "published_epoch": frontier, "complete_through": complete, "has_more": complete != frontier,
        }

    def close(self, *, drain=True, timeout: float | None = None) -> bool:
        """Stop the engine, draining pending requests unless ``drain`` is false.

        Returns false if it is still stopping after ``timeout`` seconds; a
        later call waits on that same stop. A submission racing the close is
        either admitted and drained, or raises ``Closed``.
        """
        return self.engine.close(drain=drain, timeout=timeout)

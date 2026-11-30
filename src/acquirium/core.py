"""One embedded Escapement owner and Arrow transport helpers.

Durable readings, catalog publication, and execution live in Escapement.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pyarrow as pa
from escapement import Engine, NotFound, Receipt, Refused

from acquirium.internals.models import MAX_REQUEST_ROWS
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
END_OF_EPOCH = 2**64 - 1
_UTC_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class IngestResult:
    receipt: Receipt
    rows_inserted: int


def schema(mode: str) -> pa.Schema:
    return SCHEMA if mode == "numeric" else TEXT_SCHEMA


def _selected(times, values, texts, mode: str, stream: str) -> pa.RecordBatch:
    """Reshape an Escapement batch into a read in ``mode``. The engine has
    already kept only numbers or only text (see ``_VALUES``); "coalesce"
    returns every reading as text."""
    if mode == "coalesce":
        # Python's str() keeps numbers as they read elsewhere ("20.0", not "20").
        values = pa.array(
            [str(n) if s is None else s for n, s in zip(values.to_pylist(), texts.to_pylist())],
            type=pa.string(),
        )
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


# The one timestamp text Acquirium accepts: an ISO 8601 date, optionally a
# time after ``T`` or a space (to minutes, seconds, or up to nine fractional
# digits), and an offset after the time. Text without an offset is UTC.
# Chrono alone also accepts unpadded fields, surrounding spaces and extra
# digits, so this pattern decides validity and the formats below only parse.
ISO_TIMESTAMP = r"^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:[Zz]|[+-]\d{2}:?\d{2})?)?$"
_ISO_FORMATS = ("%Y-%m-%d",) + tuple(
    f"%Y-%m-%d{separator}%H:%M{seconds}{offset}"
    for separator in ("T", " ") for seconds in ("", ":%S%.f") for offset in ("", "%#z")
)


def _parse_iso(text: pl.Series) -> pl.Series:
    """Return ``text`` as Int64 UTC nanoseconds, or raise for the first invalid value.

    Each value is valid or invalid on its own, so a timestamp accepted in one
    request is accepted in any other, however a client splits its rows.
    """
    invalid = ~text.str.contains(ISO_TIMESTAMP).fill_null(False)

    def parse(unit):
        parsed = None
        for format in _ISO_FORMATS:
            attempt = text.str.to_datetime(format, time_unit=unit, time_zone="UTC", strict=False, exact=True)
            parsed = attempt if parsed is None else parsed.fill_null(attempt)
        return parsed.cast(pl.Int64)

    micros, nanos = parse("us"), parse("ns")
    # The pattern admits impossible dates such as month 13; no format parses them.
    invalid |= micros.is_null()
    if invalid.any():
        raise ValueError(f"invalid timestamp {text.filter(invalid)[0]!r}; "
                         "expected ISO 8601 such as 2026-01-01T10:00:00Z")
    # The nanosecond parser can wrap. The wider microsecond range lets us
    # detect it while retaining all nine fractional digits.
    if (nanos // 1000 != micros).fill_null(True).any():
        raise ValueError("timestamp exceeds signed UTC nanoseconds")
    return nanos


def time_ns(value: int | datetime | str | None) -> int | None:
    """Normalize an optional timestamp to signed UTC nanoseconds.

    Integers already use nanoseconds. Text must match ``ISO_TIMESTAMP``.
    Datetimes and text without a time zone are interpreted as UTC.
    """
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, datetime, str)):
        raise ValueError("timestamps must be UTC nanoseconds or ISO datetimes")
    if isinstance(value, str):
        return _parse_iso(pl.Series([value], dtype=pl.String)).item()
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        micros = (value - _UTC_EPOCH) // timedelta(microseconds=1)
        # Timestamp subclasses such as pandas.Timestamp can carry sub-microsecond precision.
        value = micros * 1000 + getattr(value, "nanosecond", 0)
    if not -(2**63) <= value < 2**63:
        raise ValueError("timestamp exceeds signed UTC nanoseconds")
    return value


def times_ns(values) -> list[int | None]:
    """Apply ``time_ns`` to each value, parsing all of the text in one pass.

    JSON requests carry their timestamps as text, so parsing it together
    keeps ingest cost per request instead of per row.
    """
    values = list(values)
    result = [None if isinstance(value, str) else time_ns(value) for value in values]
    positions = [index for index, value in enumerate(values) if isinstance(value, str)]
    if positions:
        text = pl.Series([values[index] for index in positions], dtype=pl.String)
        for index, nanos in zip(positions, _parse_iso(text).to_list()):
            result[index] = nanos
    return result


def latest_per_key(rows: pl.DataFrame) -> pl.DataFrame:
    """Keep the last row at each ``stream_uri`` and ``ts``, sorted by that key.

    A request that names a key twice stores its final row, as Escapement
    requires each key at most once per write.
    """
    return rows.unique(subset=["stream_uri", "ts"], keep="last").sort(["stream_uri", "ts"])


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


def _iso(value):
    if value is None:
        return None
    return (
        pl.Series([value], dtype=pl.Int64)
        .cast(pl.Datetime("ns", "UTC"))
        .dt.to_string("%Y-%m-%dT%H:%M:%S%.9f%:z")
        .item()
    )


class Core:
    """Acquirium's Arrow transport for Escapement."""

    def __init__(self, path: str | Path, *, history_epochs: int | None = None, **settings):
        # Escapement prunes to the last ``history_epochs`` published epochs
        # after each publication, never past a pinned snapshot or open read.
        self.engine = Engine.open(path, history_epochs=history_epochs, **settings)

    @contextmanager
    def pinned_snapshot(self, epoch=None):
        """Keep a published epoch readable throughout a handler's work.

        Leaving the block does not release the pin: Escapement holds it for
        as long as the snapshot object is referenced, so callers that must
        release it promptly drop their reference (``del snapshot``).
        """
        yield self.engine.pinned_snapshot(epoch)

    def ingest(self, source: str, request_id: str, frame: pl.DataFrame, *, replace=(),
               catalog_revision=None) -> IngestResult:
        """Submit ``stream_uri``, timezone-aware ``ts`` and ``value`` rows, or rows
        with ``operation`` ``"delete"``. Each value is stored as its row's
        ``value_kind`` (numeric when absent; see ``split_values``).

        Each stream in ``replace`` first loses all its readings, in the same
        request, so it holds exactly the rows supplied for it. The result
        includes the receipt and the normalized upsert count."""
        replace = sorted(set(replace))
        self._validate_write_frame(frame, len(replace))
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
            return self._write_readings(source, request_id, split_values(frame), replace, catalog_revision)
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
        return self._write_readings(source, request_id, rows, replace, catalog_revision)

    def ingest_stored(self, source: str, request_id: str, frame: pl.DataFrame) -> IngestResult:
        """Replay a typed reading, preserving its stored number or text verbatim."""
        self._validate_write_frame(frame, 0)
        if frame.schema["number"] not in (pl.Float64, pl.Null) or frame.schema["text"] not in (pl.String, pl.Null):
            raise ValueError("stored readings require Float64 number and string text columns")
        if frame.select((pl.col("number").is_null() == pl.col("text").is_null()).any()).item():
            raise ValueError("each stored reading needs exactly one of number or text")
        rows = frame.with_columns(
            pl.lit("upsert").alias("operation"), pl.col("number").cast(pl.Float64), pl.col("text").cast(pl.String),
        )
        return self._write_readings(source, request_id, rows, ())

    @staticmethod
    def _validate_write_frame(frame: pl.DataFrame, replacements: int) -> None:
        if frame.height + replacements > MAX_REQUEST_ROWS:
            raise ValueError(f"a request may contain at most {MAX_REQUEST_ROWS:,} rows")
        dtype = frame.schema["ts"]
        if not isinstance(dtype, pl.Datetime) or dtype.time_zone is None:
            raise ValueError("ts must be a timezone-aware datetime column")

    def _write_readings(self, source, request_id, rows, replace, catalog_revision=None):
        # A row with neither a number nor text deletes the key.
        rows = latest_per_key(rows)
        count = rows.height - rows["operation"].eq("delete").sum()
        payload = rows.select(
            pl.col("stream_uri").alias("stream"), pl.col("ts").alias("time"), "number", "text"
        ).to_arrow()
        deletes = [(stream, None, None) for stream in replace]
        receipt = self.engine.write(
            source, request_id, payload, deletes=deletes, catalog_revision=catalog_revision,
        )
        return IngestResult(receipt, count)

    def activate(self, request_id: str, plan, *, modules=()):
        """Admit activation of a complete plan and any supplied modules."""
        return self.engine.activate_modules(request_id, plan, modules)

    def publish_catalog(self, request_id: str, revision: str, plan=None, *, modules=()):
        """Admit a durable semantic revision with the optional plan it prepared."""
        return self.engine.publish_catalog(request_id, revision, plan, modules=modules)

    def write_group(self, source: str, request_id: str, rows):
        """Admit an already-normalized Arrow recording as one inbox request."""
        return self.engine.write_group(source, request_id, rows)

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

    def plan_at(self, epoch=None):
        return self.engine.snapshot(epoch).plan()

    def batches(
        self,
        stream: str,
        *,
        start=None,
        end=None,
        limit=None,
        order="asc",
        batch_size=10_000,
        epoch=None,
        mode="numeric",
        snapshot=None,
    ):
        """Stream a half-open time range from one published epoch.

        The row limit applies after value-mode filtering. Even an empty
        result yields a batch so Arrow readers receive the requested schema.
        """
        lo, hi = _read_range(start, end, limit, order, batch_size, mode)
        try:
            if snapshot is None:
                snapshot = self.engine.snapshot(epoch)
        except NotFound as error:
            raise ValueError("epoch is not published") from error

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
                earliest=_iso(row.get("first")),
                latest=_iso(row.get("last")),
            )
        return result

    def changes(self, *, epoch=0, ordinal=0, limit=1000):
        """Page signed changes derived from the engine's version rows."""
        if any(type(value) is not int or not 0 <= value < 2**64 for value in (epoch, ordinal)):
            raise ValueError("epoch and ordinal must be unsigned 64-bit integers")
        if type(limit) is not int or not 1 <= limit <= 10_000:
            raise ValueError("limit must be between 1 and 10,000")
        status = self.engine.status()
        frontier, retention = status["published"], status["retention"]
        if epoch > frontier or (epoch == 0 and ordinal != 0):
            raise ValueError("cursor must refer to published history")
        if epoch < retention:
            raise Refused(f"cursor epoch {epoch} is before retention epoch {retention}")
        if retention and epoch == retention and ordinal != END_OF_EPOCH:
            raise Refused(f"change ordinals at retention epoch {retention} are unavailable")
        first = max(1, retention + 1, epoch)
        # Resuming inside the cursor's epoch skips the changes it has seen.
        skip = min(ordinal + 1, END_OF_EPOCH) if first == epoch else 0
        feed = self.engine.snapshot(frontier).changes(first - 1, skip=skip, limit=limit + 1)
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
        # One change past the page tells where the complete epochs end.
        complete = frontier if len(page) <= limit else page.pop()["epoch"] - 1
        last = page[-1] if page else {"epoch": epoch, "ordinal": ordinal}
        if complete and last["epoch"] <= complete:
            last = {"epoch": complete, "ordinal": END_OF_EPOCH}
        return {
            "changes": page, "cursor": {"epoch": last["epoch"], "ordinal": last["ordinal"]},
            "published_epoch": frontier, "complete_through": complete, "has_more": complete != frontier,
        }

    def close(self, *, drain=True, timeout: float | None = None) -> bool:
        """Stop the engine, draining pending requests unless ``drain`` is false.

        Returns false if it is still stopping after ``timeout`` seconds; a
        later call waits on that same stop. A submission racing the close is
        either admitted and drained, or raises ``Closed``.
        """
        return self.engine.close(drain=drain, timeout=timeout)

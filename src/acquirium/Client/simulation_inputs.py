"""Turn local trial inputs into the readings a worker receives.

Normalize time before comparing keys. Wide columns are independent streams,
so a missing cell contributes no reading, even on a correction row. Perform
the ingest deduplication separately per role, since two roles can read the
same stream.
"""

from collections.abc import Mapping

import polars as pl

from acquirium.core import latest_per_key
from acquirium.internals.timestamps import _parse_iso, times_ns
from acquirium.Storage.values import split_values, typed_value_series

_TIME = pl.Datetime("ns", "UTC")


def _from_pandas(data, label):
    """Convert once, preserving object columns Arrow cannot infer losslessly."""
    import pandas as pd

    if not isinstance(data, pd.DataFrame):
        raise TypeError(f"input {label!r} requires a pandas or Polars DataFrame")
    if "time" not in data and isinstance(data.index, pd.DatetimeIndex):
        data = data.assign(time=data.index)

    # A column of Timestamps in different zones becomes an object column.
    # Arrow infers microseconds for it, merging distinct keys. It also
    # cannot infer one type for a sensor with numbers and fault codes.
    # Send those columns through the same scalar paths as batch ingest.
    mixed = {}
    for name, dtype in data.dtypes.items():
        if dtype != object or name == "stream":
            continue
        column = data[name]
        kind = pd.api.types.infer_dtype(column)
        if not kind.startswith("mixed") and not (name == "time" and kind == "datetime"):
            continue
        values = column.where(column.notna(), None).tolist()
        if name == "time":
            data = data.assign(time=pd.array(times_ns(values), dtype="Int64"))
        else:
            mixed[name] = typed_value_series(values).alias(str(name))
    if mixed:
        return pl.from_pandas(data.drop(columns=list(mixed))).with_columns(*mixed.values())
    return pl.from_pandas(data)


def _frame(data, label):
    """Honor an explicit time column, falling back to a pandas DatetimeIndex."""
    if not isinstance(data, pl.DataFrame):
        data = _from_pandas(data, label)
    if "time" not in data:
        raise ValueError(f"input {label!r} needs a 'time' column or a pandas DatetimeIndex")
    times = data["time"]
    if times.null_count():
        raise ValueError(f"input {label!r} has a missing timestamp")
    if times.dtype == pl.String:
        times = _parse_iso(times)
    elif isinstance(times.dtype, pl.Datetime) or times.dtype == pl.Date:
        # Check the wider date range before converting to nanoseconds. A
        # cast from years outside that range would silently wrap.
        micros = times.dt.epoch("us")
        times = times.dt.epoch("ns")
        if (times // 1000 != micros).fill_null(True).any():
            raise ValueError(f"input {label!r} timestamp exceeds signed UTC nanoseconds")
    elif times.dtype.is_integer() or times.is_empty():
        times = times.cast(pl.Int64, strict=False)
    else:
        raise ValueError(f"input {label!r} timestamps must be ISO datetimes or UTC nanoseconds")
    if times.null_count() or times.is_in([-(2**63), 2**63 - 1]).any():
        raise ValueError(f"input {label!r} timestamp is outside the engine's supported range")
    return data.with_columns(times.cast(_TIME).alias("time"))


def _readings(data, label, stream=None):
    """Apply the same finite-number and missing-observation rules as ingest."""
    if not {"value", "text"}.intersection(data.columns):
        raise ValueError(f"input {label!r} needs a 'value' or 'text' column")
    if stream is not None or "stream" not in data:
        data = data.with_columns(pl.lit(label if stream is None else stream).alias("stream"))
    if data["stream"].null_count() or (data["stream"].cast(pl.String) == "").any():
        raise ValueError(f"input {label!r} needs a nonempty stream identity for every row")

    def split(column, kind):
        """Keep row positions so a text correction can supersede a number."""
        frame = data.select(
            pl.col("time").alias("ts"), pl.col("stream").cast(pl.String).alias("stream_uri"),
            pl.col(column).alias("value"), pl.lit(kind).alias("value_kind"),
        )
        return split_values(frame.with_row_index())

    if "value" not in data:
        return split("text", "text").drop("index")
    if "text" not in data:
        return split("value", "numeric").drop("index")
    # Check after dropping missing observations. A numeric NaN next to
    # fault text denotes one reading in both pandas and Polars.
    rows = pl.concat([split("value", "numeric"), split("text", "text")])
    if rows["index"].is_duplicated().any():
        raise ValueError(f"input {label!r} needs only one of 'value' and 'text' per reading")
    return rows.sort("index").drop("index")


def _collection(data, label):
    """Recognize a mapping, a long frame, or unambiguous sensor columns."""
    if isinstance(data, Mapping):
        if not data or any(not isinstance(key, str) or not key for key in data):
            raise ValueError(f"collection {label!r} needs nonempty stream names")
        return pl.concat([_readings(_frame(frame, label), label, stream)
                          for stream, frame in data.items()])
    frame = _frame(data, label)
    sensors = [column for column in frame.columns if column != "time"]
    if "stream" in sensors and {"value", "text"}.intersection(sensors):
        return _readings(frame, label)
    if not sensors or {"stream", "value", "text"}.intersection(sensors):
        raise ValueError(
            f"ambiguous collection {label!r}: use a long frame with 'stream' and 'value' or "
            "'text', or a dictionary of DataFrames keyed by stream"
        )
    # Normalize each column in its own dtype. Unpivoting mixed columns
    # first could turn numbers into strings or round large integers.
    return pl.concat([_readings(frame.select("time", pl.col(name).alias("value")), label, name)
                      for name in sensors])


def local_readings(inputs, collections):
    """Bind each label to its observations, keeping the last correction per key."""
    frames = []
    for label, data in inputs.items():
        if label in collections:
            rows = _collection(data, label)
        else:
            rows = _readings(_frame(data, label), label)
            if rows["stream_uri"].n_unique() > 1:
                raise ValueError(f"input {label!r} binds one stream, use collection_inputs for several")
        frames.append(latest_per_key(rows).select(
            pl.lit(label).alias("role"), pl.col("stream_uri").alias("stream"),
            pl.col("ts").alias("time"), pl.col("number").alias("value"), "text",
        ))
    return pl.concat(frames)

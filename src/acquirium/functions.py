"""The calling convention between the epoch worker and a calculation class.

The worker calls ``_results(inputs, context, previous)`` once per window and
instance, and gets ``{port: value}`` back. ``aq.Transform`` implements it by
calling ``calculate(self, inputs, context)``, or ``calculate(self, inputs,
context, previous)`` for a sequential transform, which runs its windows in time
order. ``aq.CanonicalTransform`` calls ``calculate(self, readings, context)`` and
returns its row at the output time, or a whole bucket when requested.
The arguments are:

``inputs``
    A dict with one Polars frame per declared input label. Each has ``time``
    (UTC, with nanosecond precision in fixed buckets), ``value`` (Float64),
    ``text`` (String) and
    ``stream`` (the reference read). A collection's frame adds one String
    column per alias of its input query, holding the entity or point that
    row was matched through. A bound input without readings in the window
    is an empty frame with the same schema.

``readings``
    A canonical's single input frame, with the ordinary columns.

``context``
    ``output_time``, ``window_start`` and ``window_end`` as timezone-aware
    datetimes, ``scope`` (the instance's scope URI, or the app name when the
    app has no ``for_each``) and ``parameters`` (the instance's constants
    merged with the scope's own).

``previous``
    The instance's earlier results: ``previous.output_time`` (None before
    the first window) and ``previous.value(port, default=None)``.

The results hold every declared port, each value a number, a string, or
None, all at ``output_time``; None clears that window's result. A port that
replaces an input takes a number or a string, since it continues that
input's stream; any other port takes what its value kind says. A fixed bucket
can also publish result frames at their row timestamps.

This module is part of the worker's runtime identity (see
``function_runtime.runtime_manifest``): changing it requires reinstalling apps with ``acquirium reload``.
"""

from datetime import datetime, timedelta
import json
from numbers import Real

import polars as pl

from acquirium.internals.timestamps import datetime_from_ns

_TIME = pl.Datetime("us", "UTC")
SCHEMA = {
    "time": _TIME,
    "value": pl.Float64,
    "text": pl.String,
}
# Frame columns the worker sets or joins on; a query alias may not reuse one.
RESERVED_COLUMNS = frozenset({"time", "value", "text", "stream", "role"})


class Previous:
    """A sequential instance's results from its previous window."""

    __slots__ = ("output_time", "_values")

    def __init__(self, output_time=None, values=None):
        self.output_time = output_time
        self._values = values or {}

    def value(self, port, default=None):
        """The previous window's value on ``port``, or ``default`` if it had none."""
        value = self._values.get(port)
        return default if value is None else value

    def __repr__(self):
        return f"Previous(output_time={self.output_time!r}, values={self._values!r})"


def _check_time_column(series, *, allow_nanoseconds=False):
    if not isinstance(series.dtype, pl.Datetime) or series.dtype.time_zone is None:
        raise TypeError(f"{series.name!r} must be a timezone-aware datetime column")
    if not allow_nanoseconds and series.dtype.time_unit == "ns" and (series.cast(pl.Int64) % 1000 != 0).any():
        raise ValueError("transform timestamps must have microsecond precision")


def _datetime(ns, *, boundary=False):
    # Exclusive nanosecond bounds become exclusive microsecond bounds. With
    # microsecond-aligned readings, both select exactly the same samples.
    if not boundary and ns % 1000:
        raise ValueError("transform timestamps must have microsecond precision")
    return datetime_from_ns(ns, round_up=boundary)


def _readings(frame, inputs, *, time_type=_TIME):
    """The window's readings joined to their binding's alias columns.

    Each binding's context holds ``aliases`` (one entity or point URI per
    query alias) and, for a canonical with ``unit=``, the ``conversion``
    factors from that stream's unit. Of two bindings of one stream to one
    input, the later wins, as the plan orders them.
    """
    aliases, rows = [], []
    for bound in inputs:
        context = json.loads(bound["context"])
        names = context.get("aliases", {})
        aliases.extend(name for name in names if name not in aliases)
        conversion = context.get("conversion")
        rows.append({
            "role": bound["role"], "stream": bound["stream"], "aliases": names,
            "scale": None if conversion is None else (
                float(conversion["from_multiplier"]) / float(conversion["to_multiplier"])),
            "shift": None if conversion is None else (
                float(conversion["from_offset"]) * float(conversion["from_multiplier"])
                / float(conversion["to_multiplier"]) - float(conversion["to_offset"])),
        })
    # The worker already tags each reading with its role and stream. A
    # plain binding adds nothing, so avoid a Polars join for each window.
    if not aliases and all(row["scale"] is None for row in rows):
        if frame.schema["time"] == time_type:
            return frame
        return frame.with_columns(pl.col("time").cast(time_type))
    schema = {"role": pl.String, "stream": pl.String, "__scale": pl.Float64, "__shift": pl.Float64,
              **{name: pl.String for name in aliases}}
    bindings = pl.DataFrame(
        [{"role": row["role"], "stream": row["stream"], "__scale": row["scale"], "__shift": row["shift"],
          **{name: row["aliases"].get(name) for name in aliases}} for row in rows],
        schema=schema,
    ).unique(subset=["role", "stream"], keep="last", maintain_order=True)
    public = frame.join(bindings, on=["role", "stream"], how="left", maintain_order="left")
    # (value + from_offset) * from_multiplier / to_multiplier - to_offset
    value = pl.col("value")
    return public.with_columns(
        pl.when(pl.col("__scale").is_null()).then(value)
        .otherwise(value * pl.col("__scale") + pl.col("__shift")).alias("value"),
        pl.col("time").cast(time_type),
    )


def _input_frames(readings, roles):
    """One frame per declared input label.

    An ordinary input has exactly ``time``, ``value``, ``text`` and
    ``stream``. A collection adds one String column per alias of its query,
    in the declared order, so its schema does not depend on which streams
    have readings in this window.
    """
    if len(roles) == 1:
        ((role, spec),) = roles.items()
        aliases = spec["aliases"] if spec["collection"] else []
        if not aliases:
            return {role: readings.select("time", "value", "text", "stream")}
    frames = {}
    for role, spec in roles.items():
        aliases = spec["aliases"] if spec["collection"] else []
        rows = readings.filter(pl.col("role") == role)
        frames[role] = rows.select(
            "time", "value", "text", "stream",
            *(pl.col(name) if name in rows.columns else pl.lit(None, pl.String).alias(name)
              for name in aliases),
        )
    return frames


def _previous(rows, own_ports, window):
    """The latest earlier window's values, keyed by port.

    A fixed window's output can fall anywhere in its bucket, so rows are
    collected under their bucket's anchor.
    """
    by_time = {}
    for row in rows:
        time = row["time"]
        if window["kind"] == "fixed":
            width = timedelta(microseconds=window["width_ns"] // 1000)
            time -= (time - _datetime(window["origin_ns"])) % width
        by_time.setdefault(time, {})[own_ports[row["stream"]]] = (
            row["text"] if row["value"] is None else row["value"])
    if not by_time:
        return Previous()
    latest = max(by_time)
    return Previous(latest, by_time[latest])


def _call_input(frame, context, window, roles):
    """Split the worker's call into input frames, the public context, and previous results."""
    own = {bound["stream"]: bound["port"] for bound in context["inputs"] if "port" in bound}
    previous = Previous()
    if own:
        mine = pl.col("stream").is_in(list(own))
        earlier, frame = frame.filter(mine), frame.filter(~mine)
        rows = earlier.select("stream", pl.col("time").cast(_TIME), "value", "text").iter_rows(named=True)
        previous = _previous(rows, own, window)
    fixed_bucket = window["kind"] == "fixed"
    _check_time_column(frame["time"], allow_nanoseconds=fixed_bucket)
    readings = _readings(
        frame, [bound for bound in context["inputs"] if "port" not in bound],
        time_type=pl.Datetime("ns", "UTC") if fixed_bucket else _TIME,
    )
    start, end = context["body_ns"]
    if window["kind"] == "rolling":
        start = max(-(2**63), start - window["lookback_ns"])
        end = min(2**63 - 1, end + window.get("lookahead_ns", 0))
    public_context = {
        "output_time": _datetime(context["anchor_ns"]),
        "window_start": _datetime(start, boundary=True),
        "window_end": _datetime(end, boundary=True),
        "scope": context["instance"],
        "parameters": dict(context["parameters"]),
    }
    return _input_frames(readings, roles), public_context, previous


def _scalar(port, kind, value, output_time):
    """One port's result row at the window's output time. ``kind`` is None
    for a port that replaces an input, which keeps text and numbers alike."""
    if value is None:
        return pl.DataFrame(schema=SCHEMA)
    if kind == "text" or (kind is None and isinstance(value, str)):
        if not isinstance(value, str):
            raise TypeError(f"text output {port!r} must be a string or None, not {type(value).__name__}")
        row = {"time": [output_time], "value": [None], "text": [value]}
    else:
        if isinstance(value, bool) or not isinstance(value, Real):
            raise TypeError(f"output {port!r} must be a number or None, not {type(value).__name__}")
        row = {"time": [output_time], "value": [float(value)], "text": [None]}
    return pl.DataFrame(row, schema=SCHEMA)


def _transform_outputs(outputs, ports, output_time, *, fixed_bucket):
    """Validate a ``{port: value}`` result; every declared port is required."""
    if not isinstance(outputs, dict):
        raise TypeError(f"a transform function returns a dict of its outputs, not {type(outputs).__name__}")
    missing, unexpected = ports.keys() - outputs.keys(), outputs.keys() - ports.keys()
    if missing or unexpected:
        detail = "; ".join(part for part in (
            f"missing {sorted(missing)}" if missing else "",
            f"unexpected {sorted(map(str, unexpected))}" if unexpected else "",
        ) if part)
        raise ValueError(f"a transform function returns every declared output: {detail}")
    frames = {}
    for port, kind in ports.items():
        value = outputs[port]
        if fixed_bucket and isinstance(value, pl.DataFrame):
            frames[port] = _bucket_rows(port, kind, value, output_time)
        else:
            if not fixed_bucket and kind is None:
                value = value_at(value, output_time)
            frames[port] = _scalar(port, kind, value, output_time)
    return frames


def _check_result_frame(output, *, allow_nanoseconds=False):
    """Check the time and value columns shared by transform result frames."""
    if not isinstance(output, pl.DataFrame):
        raise TypeError(f"a frame result must be a Polars DataFrame, not {type(output).__name__}")
    if "time" not in output.columns or not {"value", "text"} & set(output.columns):
        raise ValueError("a result frame needs 'time' and 'value' or 'text' columns")
    unexpected = set(output.columns) - SCHEMA.keys()
    if unexpected:
        raise ValueError(f"unexpected result columns: {sorted(unexpected)}")
    times = output["time"]
    _check_time_column(times, allow_nanoseconds=allow_nanoseconds)
    # Check the source unit before casting, which could wrap an out-of-range timestamp.
    nanos_per_tick = {"ns": 1, "us": 1000, "ms": 1_000_000}[times.dtype.time_unit]
    ticks = times.cast(pl.Int64)
    if ((ticks < -(2**63 // nanos_per_tick)) | (ticks > (2**63 - 1) // nanos_per_tick)).any():
        raise ValueError("output timestamp is outside the engine's supported range")


def value_at(output, output_time):
    """Return a canonical frame's value or fault text at the output time."""
    _check_result_frame(output)
    rows = output.with_columns(pl.col("time").cast(_TIME)).filter(pl.col("time") == output_time)
    if rows.height > 1:
        raise ValueError("a canonical function returns at most one row per time")
    if rows.is_empty():
        return None
    row = rows.row(0, named=True)
    if row.get("text") is not None:
        return row["text"]
    return row.get("value")


def _bucket_rows(port, kind, output, output_time):
    """Stamp untimed results and pass timestamped rows to the engine for validation."""
    if not output.columns:
        return pl.DataFrame(schema=SCHEMA)
    if "time" not in output.columns:
        if output.height > 1:
            raise ValueError(f"port {port!r} must supply timestamps for multiple bucket rows")
        output = output.with_columns(pl.lit(output_time, dtype=_TIME).alias("time"))
    _check_result_frame(output, allow_nanoseconds=True)
    if output["time"].null_count():
        raise ValueError(f"port {port!r} has a missing timestamp")
    if kind == "numeric" and "text" in output.columns and output["text"].is_not_null().any():
        raise TypeError(f"port {port!r} must return numeric rows")
    if kind == "text" and "value" in output.columns and output["value"].is_not_null().any():
        raise TypeError(f"port {port!r} must return text rows")
    text = pl.col("text").cast(pl.String) if "text" in output.columns else pl.lit(None, pl.String)
    value = pl.col("value").cast(pl.Float64) if "value" in output.columns else pl.lit(None, pl.Float64)
    return output.select(
        pl.col("time").cast(pl.Datetime("ns", "UTC")),
        pl.when(text.is_null()).then(value).alias("value"),
        text.alias("text"),
    ).filter(pl.col("value").is_not_null() | pl.col("text").is_not_null())


def _batch_bucket_rows(port, kind, output):
    """Validate and normalize one port's batch result frame (`window, time, value[, text]`)."""
    if not isinstance(output, pl.DataFrame):
        raise TypeError(f"a batch frame result must be a Polars DataFrame, not {type(output).__name__}")
    if "window" not in output.columns or "time" not in output.columns or not {"value", "text"} & set(output.columns):
        raise ValueError("a batch result frame needs 'window', 'time' and 'value' or 'text' columns")
    unexpected = set(output.columns) - {"window", "time", "value", "text"}
    if unexpected:
        raise ValueError(f"unexpected result columns: {sorted(unexpected)}")
    _check_time_column(output["time"], allow_nanoseconds=True)
    if kind == "numeric" and "text" in output.columns and output["text"].is_not_null().any():
        raise TypeError(f"port {port!r} must return numeric rows")
    if kind == "text" and "value" in output.columns and output["value"].is_not_null().any():
        raise TypeError(f"port {port!r} must return text rows")
    text = pl.col("text").cast(pl.String) if "text" in output.columns else pl.lit(None, pl.String)
    value = pl.col("value").cast(pl.Float64) if "value" in output.columns else pl.lit(None, pl.Float64)
    return output.select(
        pl.col("window").cast(pl.UInt32),
        pl.col("time").cast(pl.Datetime("ns", "UTC")),
        pl.when(text.is_null()).then(value).alias("value"),
        text.alias("text"),
    ).filter(pl.col("value").is_not_null() | pl.col("text").is_not_null())


def calculation(cls, window, ports, roles, *, sequential=False):
    """Adapt a calculation class to the worker's per-window call.

    ``ports`` maps each output port to its value kind, or None for a port
    that replaces an input, and ``roles`` each input label to
    ``{"collection": bool, "aliases": [...]}``. Each call builds the class
    without running ``__init__``, the way the declaration describes it:
    ``self`` carries the class's attributes and methods only, so no state
    leaks from one window to the next.

    Non-sequential fixed-bucket classes that also define ``calculate_batch``
    opt into Escapement's vectorized batch path (``__escapement_batch__``);
    any binding aliases, unit conversions, exceptions, or validation failures
    fall back transparently to the per-window call.
    """
    fixed_bucket = window["kind"] == "fixed"

    def call(frame, context):
        inputs, public_context, previous = _call_input(frame, context, window, roles)
        instance = object.__new__(cls)
        outputs = instance._results(inputs, public_context, previous if sequential else None)
        return _transform_outputs(
            outputs, ports, public_context["output_time"], fixed_bucket=fixed_bucket,
        )

    if fixed_bucket and not sequential and callable(getattr(cls, "calculate_batch", None)):
        has_aliases = any(spec["collection"] and spec["aliases"] for spec in roles.values())

        def batch_call(rows_df, windows_df, inputs_df, batch_context):
            if has_aliases:
                return NotImplemented
            # Bindings carrying unit conversion factors use the per-window path.
            if inputs_df.height > 0 and inputs_df["context"].str.contains('"conversion"', literal=True).any():
                return NotImplemented
            if len(roles) == 1:
                (only_role,) = roles
                batch_inputs = {only_role: rows_df.select("window", "time", "value", "text", "stream")}
            else:
                batch_inputs = {
                    role: rows_df.filter(pl.col("role") == role).select("window", "time", "value", "text", "stream")
                    for role in roles
                }
            public_context = {
                "windows": windows_df,
                "parameters": batch_context["parameters"],
            }
            instance = object.__new__(cls)
            outputs = instance._results_batch(batch_inputs, public_context)
            if outputs is NotImplemented:
                return NotImplemented
            if not isinstance(outputs, dict) or outputs.keys() != ports.keys():
                raise ValueError("a batch transform function must return a dict of every declared port")
            return {port: _batch_bucket_rows(port, kind, outputs[port]) for port, kind in ports.items()}

        call.__escapement_batch__ = batch_call

    return call


__all__ = ["Previous", "SCHEMA", "value_at"]

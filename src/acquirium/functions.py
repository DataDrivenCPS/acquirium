"""The calling convention between the epoch worker and a calculation class.

The worker calls ``_results(inputs, context, previous)`` once per window and
instance, and gets ``{port: value}`` back. ``aq.Transform`` implements it by
calling ``calculate(self, inputs, context)``, or ``calculate(self, inputs,
context, previous)`` for a sequential transform, which runs its windows in time
order. ``aq.CanonicalTransform`` calls ``calculate(self, readings, context)`` and
keeps the row of the frame it returns at the output time (``value_at``).
The arguments are:

``inputs``
    A dict with one Polars frame per declared input label. Each has ``time``
    (UTC microseconds), ``value`` (Float64), ``text`` (String) and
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
input's stream; any other port takes what its value kind says.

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


def _check_datetime(value):
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise TypeError("function timestamps must be timezone-aware datetimes")
    if getattr(value, "nanosecond", 0):
        raise ValueError("transform timestamps must have microsecond precision")


def _check_time_column(series):
    if not isinstance(series.dtype, pl.Datetime) or series.dtype.time_zone is None:
        raise TypeError(f"{series.name!r} must be a timezone-aware datetime column")
    if series.dtype.time_unit == "ns" and (series.cast(pl.Int64) % 1000 != 0).any():
        raise ValueError("transform timestamps must have microsecond precision")


def _datetime(ns, *, boundary=False):
    # Exclusive nanosecond bounds become exclusive microsecond bounds. With
    # microsecond-aligned readings, both select exactly the same samples.
    if not boundary and ns % 1000:
        raise ValueError("transform timestamps must have microsecond precision")
    return datetime_from_ns(ns, round_up=boundary)


def _readings(frame, inputs):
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
        pl.col("time").cast(_TIME),
    )


def _input_frames(readings, roles):
    """One frame per declared input label.

    An ordinary input has exactly ``time``, ``value``, ``text`` and
    ``stream``. A collection adds one String column per alias of its query,
    in the declared order, so its schema does not depend on which streams
    have readings in this window.
    """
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
    mine = pl.col("stream").is_in(list(own))
    earlier, frame = frame.filter(mine), frame.filter(~mine)
    _check_time_column(frame["time"])
    readings = _readings(frame, [bound for bound in context["inputs"] if "port" not in bound])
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
    rows = earlier.select("stream", pl.col("time").cast(_TIME), "value", "text").iter_rows(named=True)
    return _input_frames(readings, roles), public_context, _previous(rows, own, window)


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


def _transform_outputs(outputs, ports, output_time):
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
    return {port: _scalar(port, ports[port], outputs[port], output_time) for port in ports}


def value_at(output, output_time):
    """The value of a canonical's frame at the output time, or None.

    The frame has ``time`` and ``value`` or ``text``. A row with text keeps
    it, as a numeric stream keeps a fault code.
    """
    if not isinstance(output, pl.DataFrame):
        raise TypeError(f"a canonical function returns a Polars DataFrame, not {type(output).__name__}")
    if "time" not in output.columns or not {"value", "text"} & set(output.columns):
        raise ValueError("a canonical function returns 'time' and 'value' or 'text' columns")
    unexpected = set(output.columns) - SCHEMA.keys()
    if unexpected:
        raise ValueError(f"unexpected canonical columns: {sorted(unexpected)}")
    _check_time_column(output["time"])
    us = output["time"].dt.epoch("us")
    if ((us < -((2**63) // 1000)) | (us > (2**63 - 1) // 1000)).any():
        raise ValueError("output timestamp is outside the engine's supported range")
    rows = output.with_columns(pl.col("time").cast(_TIME)).filter(pl.col("time") == output_time)
    if rows.height > 1:
        raise ValueError("a canonical function returns at most one row per time")
    if rows.is_empty():
        return None
    row = rows.row(0, named=True)
    if row.get("text") is not None:
        return row["text"]
    return row.get("value")


def calculation(cls, window, ports, roles, *, sequential=False):
    """Adapt a calculation class to the worker's per-window call.

    ``ports`` maps each output port to its value kind, or None for a port
    that replaces an input, and ``roles`` each input label to
    ``{"collection": bool, "aliases": [...]}``. Each call builds the class
    without running ``__init__``, the way the declaration describes it:
    ``self`` carries the class's attributes and methods only, so no state
    leaks from one window to the next.
    """
    def call(frame, context):
        inputs, public_context, previous = _call_input(frame, context, window, roles)
        instance = object.__new__(cls)
        outputs = instance._results(inputs, public_context, previous if sequential else None)
        return _transform_outputs(outputs, ports, public_context["output_time"])

    return call


__all__ = ["Previous", "SCHEMA", "value_at"]

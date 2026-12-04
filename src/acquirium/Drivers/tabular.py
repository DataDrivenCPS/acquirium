"""Wide/narrow observation reshaping for drivers.

These are plain functions, not a base class: a driver reads its own file format
however it likes, then calls :func:`to_observations` to get canonical
``(ts, stream_name, value)`` rows. Nothing here knows about drivers, config, or
the graph.
"""

from __future__ import annotations

import logging
import re

import polars as pl

from acquirium.internals.timestamps import to_timestamp

logger = logging.getLogger("acquirium.tabular")


def to_observations(
    df: pl.DataFrame,
    *,
    time_col: str | None = None,
    date_col: str | None = None,
    clock_col: str | None = None,
    id_col: str = "id",
    value_col: str = "value",
    layout: str,
    date_format: str | None = None,
    timezone: str = "UTC",
    day_first: bool = False,
) -> pl.DataFrame:
    """Reshape a wide or narrow tabular frame into ``(ts, stream_name, value)``.

    ``layout`` is ``"wide"`` (one column per stream) or ``"narrow"``
    (``time``/``id``/``value`` triples). Stream names are preserved exactly;
    source-specific mapping belongs in the driver. Rows with an unparseable
    timestamp or a null value are dropped.
    """
    if layout not in {"wide", "narrow"}:
        raise ValueError("layout must be explicitly set to 'wide' or 'narrow'")
    timestamp_columns = _resolve_timestamp_columns(
        df, time_col=time_col, date_col=date_col, clock_col=clock_col
    )
    timestamp = to_timestamp(
        df[timestamp_columns[0]],
        df[timestamp_columns[1]] if len(timestamp_columns) == 2 else None,
        date_format=date_format,
        timezone=timezone,
        day_first=day_first,
    )

    df = df.with_columns(timestamp.alias("__ts"))
    unparsed = df["__ts"].null_count()
    if unparsed:
        logger.warning(
            'tabular: dropped %d row(s) with unparseable timestamps '
            '(hint: set date_format, e.g. "%%m/%%d/%%Y")', unparsed,
        )
        df = df.drop_nulls("__ts")

    if layout == "narrow":
        for col in (id_col, value_col):
            if col not in df.columns:
                raise ValueError(f"column '{col}' not found in {df.columns}")
        observations = df.select(
            pl.col("__ts").alias("ts"),
            pl.col(id_col).cast(pl.Utf8).alias("stream_name"),
            *_values(df, [value_col], ["value"]),
        ).drop_nulls("stream_name")
    else:
        streams = [c for c in df.columns if c not in (*timestamp_columns, "__ts")]
        observations = (
            df.select(
                pl.col("__ts").alias("ts"),
                *_values(df, streams, streams),
            )
            .unpivot(index="ts", variable_name="stream_name", value_name="value")
        )
    return observations.drop_nulls("value")


def _resolve_timestamp_columns(
    df: pl.DataFrame,
    *,
    time_col: str | None,
    date_col: str | None,
    clock_col: str | None,
) -> tuple[str, ...]:
    """Resolve explicit timestamp columns or a conservative common-name heuristic."""
    if time_col is not None and (date_col is not None or clock_col is not None):
        raise ValueError("set time_col or date_col/clock_col, not both")
    if clock_col is not None and date_col is None:
        raise ValueError("clock_col requires date_col")

    if time_col is not None:
        _require_columns(df, time_col)
        return (time_col,)
    if date_col is not None:
        columns = (date_col,) if clock_col is None else (date_col, clock_col)
        _require_columns(df, *columns)
        return columns

    normalized: dict[str, list[str]] = {}
    for name in df.columns:
        key = re.sub(r"[^a-z0-9]+", "", name.casefold())
        normalized.setdefault(key, []).append(name)

    # A Date + Time pair is more informative than treating Time as a complete
    # timestamp. Case and punctuation do not matter.
    if len(normalized.get("date", [])) == 1 and len(normalized.get("time", [])) == 1:
        return (normalized["date"][0], normalized["time"][0])

    date_prefixes = {
        key[:-4]: names[0]
        for key, names in normalized.items()
        if key.endswith("date") and len(names) == 1
    }
    time_prefixes = {
        key[:-4]: names[0]
        for key, names in normalized.items()
        if key.endswith("time") and len(names) == 1
    }
    pairs = sorted(set(date_prefixes) & set(time_prefixes))
    if len(pairs) == 1:
        prefix = pairs[0]
        return (date_prefixes[prefix], time_prefixes[prefix])
    if len(pairs) > 1:
        raise ValueError(
            f"multiple date/time column pairs found in {df.columns}; "
            "set date_col and clock_col explicitly"
        )

    for candidate in ("timestamp", "datetime", "ts", "time", "date"):
        matches = normalized.get(candidate, [])
        if len(matches) == 1:
            return (matches[0],)
    raise ValueError(
        f"could not identify timestamp columns in {df.columns}; set time_col, "
        "or set date_col and clock_col for split timestamps"
    )


def _require_columns(df: pl.DataFrame, *columns: str) -> None:
    missing = [name for name in columns if name not in df.columns]
    if missing:
        raise ValueError(f"timestamp column(s) {missing} not found in {df.columns}")


def _values(df: pl.DataFrame, columns: list[str], names: list[str]) -> list[pl.Expr]:
    """Preserve a common numeric dtype or use text to avoid coercion in unpivot."""
    dtypes = {df.schema[column] for column in columns}
    if len(dtypes) == 1 and (dtype := next(iter(dtypes))).is_numeric():
        return [
            (pl.col(column).fill_nan(None) if dtype.is_float() else pl.col(column)).alias(name)
            for column, name in zip(columns, names)
        ]
    return [_as_text(df, column).alias(name) for column, name in zip(columns, names)]


def _as_text(df: pl.DataFrame, column: str) -> pl.Expr:
    """Cast a value column to text, treating non-finite floats as absent."""
    if df.schema[column].is_float():
        value = pl.col(column)
        return pl.when(value.is_finite()).then(value.cast(pl.Utf8))
    return pl.col(column).cast(pl.Utf8, strict=False)

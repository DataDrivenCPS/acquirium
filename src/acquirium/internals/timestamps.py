"""Convert API timestamps and driver columns to UTC.

Reuse the driver parser for file formats, Unix epochs, and clock changes.
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import overload
from zoneinfo import ZoneInfo

import polars as pl
from dateutil.parser import isoparse

from acquirium.Drivers import tabular

# Match the UTC timezone Polars returns.
_UTC = ZoneInfo("UTC")


@overload
def to_timestamp(
    date_or_timestamp: str | datetime,
    time: None = None,
    *,
    date_format: str | None = None,
    timezone: str = "UTC",
    day_first: bool = False,
) -> datetime: ...


@overload
def to_timestamp(
    date_or_timestamp: pl.Series,
    time: pl.Series | None = None,
    *,
    date_format: str | None = None,
    timezone: str = "UTC",
    day_first: bool = False,
) -> pl.Series: ...


def to_timestamp(
    date_or_timestamp: str | datetime | pl.Series,
    time: pl.Series | None = None,
    *,
    date_format: str | None = None,
    timezone: str = "UTC",
    day_first: bool = False,
) -> datetime | pl.Series:
    """Convert a timestamp or column to UTC.

    A string or datetime returns a datetime or raises ValueError. A Series
    keeps its name and row order and uses null for invalid times.
    ``timezone`` applies to naive values. Pass ``time`` to join date and
    clock columns of equal length.
    """
    if isinstance(date_or_timestamp, pl.Series):
        return tabular.to_timestamp(
            date_or_timestamp, time, date_format=date_format, timezone=timezone, day_first=day_first
        )
    if isinstance(date_or_timestamp, (str, datetime)):
        if time is not None:
            raise TypeError("separate date/time columns require Polars Series inputs")
        return _scalar_timestamp(date_or_timestamp, date_format, timezone, day_first)
    raise TypeError("to_timestamp expects a string, datetime, or Polars Series")


def _scalar_timestamp(
    original: str | datetime, date_format: str | None, timezone: str, day_first: bool
) -> datetime:
    """Return a UTC datetime or raise ValueError."""
    value = original
    if isinstance(value, str) and date_format is None:
        value = re.sub(r"(?i)\s+UTC$", "Z", value.strip())
        try:
            value = isoparse(value)
        except ValueError:
            pass  # Try the driver parser for export formats.

    # Avoid making a one-row Polars column for each experiment timestamp.
    # Polars converts datetime subclasses to plain datetimes.
    if type(value) is datetime:
        if value.utcoffset() is not None:
            return value.astimezone(_UTC)
        if value.tzinfo is None and timezone == "UTC":
            return value.replace(tzinfo=_UTC)

    result = tabular.to_timestamp(
        pl.Series("timestamp", [value]), date_format=date_format, timezone=timezone, day_first=day_first
    ).item()
    if result is None:
        raise ValueError(f"invalid or ambiguous timestamp {original!r}")
    return result

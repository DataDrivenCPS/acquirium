"""Convert API timestamps and driver columns to UTC.

Escapement requests use signed UTC nanoseconds and accept ISO 8601 text.
Driver columns also accept export formats and Unix epochs.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import overload
from zoneinfo import ZoneInfo

import polars as pl
from dateutil.parser import isoparse

from acquirium.Drivers import tabular

UTC_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def datetime_from_ns(ns: int, *, round_up: bool = False) -> datetime:
    """The UTC datetime of ``ns``, rounded down to the microsecond, or up
    with ``round_up``."""
    us = -(-ns // 1000) if round_up else ns // 1000
    return UTC_EPOCH + timedelta(microseconds=us)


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
        micros = (value - UTC_EPOCH) // timedelta(microseconds=1)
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


def iso_from_ns(value: int | None) -> str | None:
    """``value`` as ISO 8601 UTC text with nine fractional digits, or None."""
    if value is None:
        return None
    return (
        pl.Series([value], dtype=pl.Int64)
        .cast(pl.Datetime("ns", "UTC"))
        .dt.to_string("%Y-%m-%dT%H:%M:%S%.9f%:z")
        .item()
    )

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

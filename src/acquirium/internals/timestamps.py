"""UTC timestamps: the nanosecond integers Escapement stores and the
datetimes Python code works with.

``to_timestamp`` turns a string, a Python datetime or a Polars column into
UTC. Drivers use it on the timestamps they read, and the client, the
experiment API and the ledger use it on the timestamps callers pass. Scalar
datetimes take a direct path; everything else goes through Polars, which
also decides ambiguous and nonexistent local times.

Timestamps in requests are stricter. ``time_ns`` and ``times_ns`` accept
only ``ISO_TIMESTAMP`` text and return the nanoseconds Escapement stores, so
a timestamp accepted in one request is accepted in any other. The export
formats ``to_timestamp`` guesses at belong to drivers reading files.

Python datetimes hold microseconds, so a conversion from nanoseconds rounds
down unless the caller asks for an exclusive bound, which rounds up.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import overload
from zoneinfo import ZoneInfo

import polars as pl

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


# The zone the Polars path stamps on its results, so both paths return the same tzinfo.
_UTC = ZoneInfo("UTC")


def _utc_datetime(value: datetime, timezone: str) -> datetime | None:
    """``value`` in UTC without Polars, or None when the Polars path must decide.

    An aware datetime converts directly, and a naive one is stamped UTC when
    ``timezone`` is UTC. A naive value in any other zone goes through Polars,
    which decides ambiguous and nonexistent local times. Subclasses such as
    ``pandas.Timestamp`` do too, so the result is always a plain datetime.
    """
    if type(value) is not datetime:
        return None
    if value.utcoffset() is not None:
        return value.astimezone(_UTC)
    if value.tzinfo is None and timezone == "UTC":
        return value.replace(tzinfo=_UTC)
    return None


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
    """Convert a timestamp or timestamp column to UTC.

    A string or Python datetime returns a timezone-aware UTC datetime.
    RFC 3339 and ISO 8601 strings, including ``Z`` and numeric offsets, are
    accepted, as is a trailing `` UTC``. Invalid or ambiguous scalar values
    raise ValueError. Python datetimes have microsecond precision.

    A Polars Series returns a Series: invalid or ambiguous entries become null.
    Native Date/Datetime columns, ISO/RFC3339 text, common delimited date/time
    forms, and integer Unix epochs are accepted. ``date_format`` overrides the
    string heuristics. Naive values are interpreted in ``timezone`` and the
    result is always UTC. Set ``day_first`` to prefer day/month ordering when a
    delimited date is genuinely ambiguous.

    Passing ``time`` joins a common split date/clock representation before
    parsing. This is deliberately a plain data conversion helper: it does not
    know about driver configuration or stream registration. ``time`` is only
    available with Series inputs.

    Examples
    --------
    >>> to_timestamp("2026-01-01T10:00:40 UTC").isoformat()
    '2026-01-01T10:00:40+00:00'
    >>> to_timestamp("2026-01-01T03:00:40-07:00").isoformat()
    '2026-01-01T10:00:40+00:00'

    For a column, the shape is preserved: two input strings produce two UTC
    datetimes in a Series with the same name.

    >>> samples = pl.Series("sample_time", ["2026-01-01T10:00:00Z", "2026-01-01T10:01:00Z"])
    >>> to_timestamp(samples).dt.strftime("%H:%M %Z").to_list()
    ['10:00 UTC', '10:01 UTC']
    """
    scalar = isinstance(date_or_timestamp, (str, datetime))
    if scalar:
        if time is not None:
            raise TypeError("separate date/time columns require Polars Series inputs")
        value = date_or_timestamp
        if isinstance(value, str) and date_format is None:
            from dateutil.parser import isoparse

            # Use the existing experiment parser for ISO forms such as week
            # dates and compact timestamps; exports still use the heuristics below.
            text = re.sub(r"(?i)\s+UTC$", "Z", value.strip())
            try:
                value = isoparse(text)
            except ValueError:
                value = text
        # A one-element Series costs tens of microseconds, which adds up for
        # callers converting row by row, such as experiment listings.
        if isinstance(value, datetime) and (fast := _utc_datetime(value, timezone)) is not None:
            return fast
        col = pl.Series("timestamp", [value])
    elif isinstance(date_or_timestamp, pl.Series):
        col = date_or_timestamp
    else:
        raise TypeError("to_timestamp expects a string, datetime, or Polars Series")
    if time is not None:
        col = pl.DataFrame({
            "__date": date_or_timestamp,
            "__time": time,
        }).select(
            pl.concat_str(
                pl.col("__date").cast(pl.Utf8),
                pl.col("__time").cast(pl.Utf8),
                separator=" ",
                ignore_nulls=False,
            ).alias(date_or_timestamp.name)
        ).to_series()

    if col.dtype == pl.Date:
        col = col.cast(pl.Datetime("us"))

    integer_types = (
        pl.Int8, pl.Int16, pl.Int32, pl.Int64,
        pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64,
    )
    if col.dtype in integer_types:
        non_null = col.drop_nulls()
        if non_null.is_empty():
            col = col.cast(pl.Datetime("us"))
        else:
            # Infer one epoch unit for the column. The median reduces the
            # influence of isolated values at a different scale.
            magnitude = abs(int(non_null.median()))
            unit = "s" if magnitude < 100_000_000_000 else "ms"
            if magnitude >= 100_000_000_000_000:
                unit = "us"
            if magnitude >= 100_000_000_000_000_000:
                unit = "ns"
            col = pl.from_epoch(col, time_unit=unit)

    if col.dtype in (pl.String, pl.Utf8):
        if col.drop_nulls().len() == 0:
            col = col.cast(pl.Datetime("us"))
        else:
            col = _parse_timestamp_text(col, date_format=date_format, day_first=day_first)

    if not isinstance(col.dtype, pl.Datetime):
        raise TypeError(f"unsupported timestamp dtype {col.dtype}")

    tz = getattr(col.dtype, "time_zone", None)
    if tz is None:
        result = col.dt.replace_time_zone(
            timezone, ambiguous="null", non_existent="null"
        ).dt.convert_time_zone("UTC")
    else:
        result = col if tz == "UTC" else col.dt.convert_time_zone("UTC")
    if scalar:
        timestamp = result.item()
        if timestamp is None:
            raise ValueError(f"invalid or ambiguous timestamp {date_or_timestamp!r}")
        return timestamp
    return result


def _parse_timestamp_text(
    col: pl.Series,
    *,
    date_format: str | None,
    day_first: bool,
) -> pl.Series:
    """Parse a text column using an explicit format or one inferred format."""
    if date_format is not None:
        return col.str.to_datetime(format=date_format, strict=False)

    # The readable UTC suffix means the same thing as ISO's Z designator.
    col = col.str.strip_chars().str.replace(r"(?i)\s+UTC$", "Z")

    # Polars' automatic parser is fast and handles ISO/RFC3339, including
    # offsets. It raises when it cannot infer a format, at which point we try
    # common export formats below.
    try:
        parsed = col.str.to_datetime(strict=False)
        if parsed.drop_nulls().len():
            return parsed
    except pl.exceptions.ComputeError:
        pass

    month_first = [
        "%m/%d/%Y",
        "%m/%d/%Y %H:%M",
        "%m/%d/%Y %H:%M:%S",
        "%m/%d/%Y %I:%M %p",
        "%m/%d/%Y %I:%M:%S %p",
    ]
    day_first_formats = [
        "%d/%m/%Y",
        "%d/%m/%Y %H:%M",
        "%d/%m/%Y %H:%M:%S",
        "%d/%m/%Y %I:%M %p",
        "%d/%m/%Y %I:%M:%S %p",
    ]
    other = [
        "%Y-%m-%d %I:%M %p",
        "%Y-%m-%d %I:%M:%S %p",
        "%Y/%m/%d",
        "%Y/%m/%d %H:%M",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %I:%M %p",
        "%Y/%m/%d %I:%M:%S %p",
        "%d-%b-%Y",
        "%d-%b-%Y %H:%M",
        "%d-%b-%Y %H:%M:%S",
    ]
    formats = (
        day_first_formats + month_first + other
        if day_first else month_first + day_first_formats + other
    )
    best: pl.Series | None = None
    best_count = 0
    # Use the export format that parses the most rows. On a tie, keep the
    # earlier format so day_first controls ambiguous dates.
    for date_format_candidate in formats:
        candidate = col.str.to_datetime(format=date_format_candidate, strict=False)
        count = candidate.drop_nulls().len()
        if count > best_count:
            best, best_count = candidate, count
    if best is None:
        return pl.Series(col.name, [None] * len(col), dtype=pl.Datetime("us"))
    return best

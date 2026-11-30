"""UTC timestamps: the nanosecond integers Escapement stores and the
datetimes Python code works with.

Python datetimes hold microseconds, so a conversion from nanoseconds rounds
down unless the caller asks for an exclusive bound, which rounds up.
"""
from datetime import datetime, timedelta, timezone

UTC_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def datetime_from_ns(ns: int, *, round_up: bool = False) -> datetime:
    """The UTC datetime of ``ns``, rounded down to the microsecond, or up
    with ``round_up``."""
    us = -(-ns // 1000) if round_up else ns // 1000
    return UTC_EPOCH + timedelta(microseconds=us)

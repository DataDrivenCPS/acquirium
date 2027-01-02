"""Pydantic models for the streaming API."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal, Any
from pydantic import BaseModel, ConfigDict, Field
from acquirium.internals.internals_namespaces import ACQUIRIUM_NS
from rdflib import URIRef
# Fixed UUID namespace for deterministic reference URI generation.
# All (source_id, stream_name) pairs are hashed within this namespace so stream URIs
# are globally unique and reproducible without any state.
_REF_URI_NAMESPACE = uuid.UUID("6a8f3c2e-4b1d-5e7f-9012-3a4b5c6d7e8f")


def looks_like_uri(value: object) -> bool:
    """True if *value* is a string already in URI form.

    The single canonical check (strict prefix form). The looser
    ``"://" in value`` variant scattered elsewhere also matches arbitrary
    text containing ``://`` and should converge here.
    """
    return isinstance(value, str) and value.startswith(
        ("http://", "https://", "urn:")
    )


def compute_stream_uri(source_id: str, stream_name: str) -> URIRef:
    """Return a deterministic UUID5 stream URI for a (source_id, stream_name) pair.

    The stream URI is the canonical stream identity exposed by the graph and
    client APIs. A point links to this reference node through
    ``ref:hasExternalReference``. Escapement uses this reference as its stream
    key. It is stable across restarts and
    can be recomputed from the same inputs.
    """
    stream_uri_str = str(uuid.uuid5(_REF_URI_NAMESPACE, f"{source_id}:{stream_name}"))
    return ACQUIRIUM_NS[stream_uri_str]


class TimeseriesInfo(BaseModel):
    row_count: int
    earliest: datetime | None = None
    latest: datetime | None = None


class Point(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    uri: str
    handle: str | None = None
    stream_uri: str | URIRef | list[str] | list[URIRef] | None = None
    types: list[str] = Field(default_factory=list)
    unit: str | None = None
    last_reported: datetime | None = None
    stream: TimeseriesInfo | None = None


class StreamInsert(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source_id: str = Field(min_length=1)
    stream_name: str = Field(min_length=1)
    values: list[tuple[Any, Any]]
    request_id: str = Field(min_length=1)
    # The stream holds exactly ``values`` afterwards; empty clears it.
    replace: bool = False


# The most rows (or mutations) one write request may carry; Core.ingest
# refuses more, so clients and drivers split larger writes.
MAX_REQUEST_ROWS = 10_000

# A larger Arrow table is split into equal requests of at least this many
# rows. DuckDB writes an insert that fills a row group, 122,880 rows, straight
# to its compressed storage. It first copies a smaller one, uncompressed, to
# its write-ahead log, which more than doubles what an import writes to disk.
# The margin is for rows a request drops, such as repeated keys.
TABLE_REQUEST_ROWS = 130_000
# The most rows one Arrow insert may carry.
MAX_TABLE_ROWS = 2 * TABLE_REQUEST_ROWS
# Tables with long text are split further, into requests of about this size.
TABLE_REQUEST_BYTES = 64 << 20

Order = Literal["asc", "desc"]


@dataclass(frozen=True)
class TimeInterval:
    """An increasing pair of timestamps, built from bounds or an anchor and duration."""

    start: datetime
    end: datetime

    def __init__(self, start: datetime | None = None, end: datetime | None = None, duration: float | None = None):
        if start is None and end is None:
            raise ValueError("Either start or end must be provided")

        if duration is not None:
            if start is not None and end is None:
                end = start + timedelta(seconds=duration)
            elif end is not None and start is None:
                start = end - timedelta(seconds=duration)
            else:
                raise ValueError("If duration is provided, only one of start or end should be provided")

        # If duration is not provided, require both bounds
        if start is None or end is None:
            raise ValueError("Both start and end must be provided (or provide duration)")

        if end <= start:
            raise ValueError("end must be after start")

        object.__setattr__(self, "start", start)
        object.__setattr__(self, "end", end)

    def serialize(self) -> dict[str, str]:
        return {"start": self.start.isoformat(), "end": self.end.isoformat()}

    def to_str(self) -> str:
        return f"{self.start.isoformat()}/{self.end.isoformat()}"

    @classmethod
    def from_str(cls, s: str) -> "TimeInterval":
        """Parse the slash-separated ISO bounds and apply interval validation."""
        start_str, end_str = s.split("/")
        return cls(start=datetime.fromisoformat(start_str), end=datetime.fromisoformat(end_str))


class TimeIntervalModel(BaseModel):
    start: datetime | None = None
    end: datetime | None = None

    def to_interval(self) -> TimeInterval:
        return TimeInterval(start=self.start, end=self.end)


class LogEntry(BaseModel):
    property_uri: str
    timestamp: datetime
    period: TimeIntervalModel
    message: str | None = None

    def to_dict(self) -> dict:
        return {
            "property_uri": self.property_uri,
            "log_time": self.timestamp.isoformat(),
            "observation_start": self.period.start.isoformat() if self.period.start else None,
            "observation_end": self.period.end.isoformat() if self.period.end else None,
            "message": self.message,
        }

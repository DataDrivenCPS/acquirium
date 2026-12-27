"""Handles for one stored stream and for a time range of it."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
import re
from typing import Any

import polars as pl

from acquirium.internals.timestamps import time_ns
from acquirium.internals.timestamps import to_timestamp as _utc
from acquirium.internals.models import compute_stream_uri
from acquirium.Client.writes import read_sequence


def _bound(value: datetime | str) -> datetime:
    """Keep explicitly nanosecond bounds precise, including aligned endpoints."""
    if isinstance(value, str) and re.search(r"\.\d{7}", value):
        # Python datetime and dateutil both discard the last three digits.
        from pandas import Timestamp
        return Timestamp(time_ns(value), unit="ns", tz="UTC")
    if hasattr(value, "nanosecond"):
        return value.tz_convert("UTC") if value.tzinfo else value.tz_localize("UTC")
    return _utc(value)


def _after_ns(value: datetime | str) -> int:
    """Include the named microsecond, or only the named nanosecond for finer bounds."""
    bound = _bound(value)
    return time_ns(bound) + (1 if hasattr(bound, "nanosecond") else 1000)


def inclusive_bounds(start: datetime | str | None, end: datetime | str | None) -> dict[str, Any]:
    """Translate inclusive stream bounds into the server's half-open interval."""
    lower = _bound(start) if start is not None else None
    upper = _after_ns(end) if end is not None else None
    if upper == 2**63:
        upper = None  # No signed timestamp can reach this exclusive bound.
    return {"start_ns": time_ns(lower), "end_ns": upper}


def samples_frame(frame: pl.DataFrame) -> pl.DataFrame:
    """Keep typed value columns intact and expose the timestamp as ``time``."""
    if frame.is_empty() and "ts" not in frame.columns:
        return pl.DataFrame(schema={"time": pl.Datetime("us", "UTC"), "value": pl.Float64})
    columns = ["number", "text"] if "number" in frame.columns else ["value"]
    return frame.select(pl.col("ts").alias("time"), *columns)


@dataclass(frozen=True)
class Stream:
    """One stored stream, identified by its reference URI.

    The handle reads the stream's current samples; it holds no data itself.
    Handles compare equal when their reference URIs do, and ``str()`` returns
    the URI. A handle returned for samples just written reads them even
    before they publish.
    """
    stream_uri: str
    _client: Any = field(default=None, repr=False, compare=False)
    # The request sequence of samples written through this handle.
    _after: int | None = field(default=None, repr=False, compare=False)
    # The display name is local. A URI alone still identifies the stream.
    _name: str | None = field(default=None, repr=False, compare=False)

    @classmethod
    def from_source(cls, source: str, name: str) -> Stream:
        """Identify a stream by its source and name without connecting to a server."""
        return cls(str(compute_stream_uri(source, name)), _name=name)

    def between(self, start: datetime | str, end: datetime | str) -> "StreamInterval":
        """Select the samples from ``start`` to ``end``, inclusive."""
        return StreamInterval(self, _bound(start), _bound(end))

    def dataframe(self, *, start: datetime | str | None = None, end: datetime | str | None = None,
                  **options: Any) -> pl.DataFrame:
        """Read the stream's samples from ``start`` to ``end``, inclusive, as
        ``time`` and ``value`` columns. With ``value_mode="typed"``, return
        ``time``, nullable Float64 ``number`` and nullable String ``text`` at
        one epoch. Each reading sets exactly one of the value columns.

        Other options (``limit``, ``order``, ``timeout``, ``value_mode``) pass
        through to the time-series read.
        """
        if self._client is None:
            raise RuntimeError("this stream handle is not bound to a client")
        if self._after is not None:
            # A caller-supplied barrier cannot undo the handle's own pending write.
            after = options.get("after")
            if after is None:
                options["after"] = self._after
            else:
                options["after"] = max(self._after, read_sequence(after, self._client.base_url))
        frame = self._client.timeseries_df(
            self.stream_uri,
            **inclusive_bounds(start, end),
            **options,
        )
        return samples_frame(frame)

    def insert_metadata(self, values: Any, *, relabel: bool = False) -> dict[str, Any]:
        """Attach metadata to the stream: ``{key: value}``.

        Written on the property the stream is linked to, with the rules of
        ``Acquirium.insert_metadata``, except ``unit``: it corrects this
        stream's unit alone (``AcquiriumClient.correct_unit``), and needs
        ``relabel=True`` when the stream has stored readings. The correction
        stays committed if a later request for the other keys fails.
        """
        if self._client is None:
            raise RuntimeError("this stream handle is not bound to a client")
        values = dict(values)
        if "unit" not in values:
            return self._client.insert_metadata({self._client.stream_property(self.stream_uri): values})
        unit = values.pop("unit")
        if values:
            # Check the other keys before the correction writes anything.
            node = self._client.stream_property(self.stream_uri)
            self._client._plan_metadata({node: values}, self._client.node_roles([node]))
        from acquirium.Client.metadata import metadata_result

        correction = self._client.correct_unit(self.stream_uri, unit, relabel=relabel)
        result = self._client.insert_metadata({node: values}) if values else {"ok": True, "nodes": 0}
        return metadata_result(result, correction)

    def __str__(self) -> str:
        return self.stream_uri

    def __repr__(self) -> str:
        return f"<Stream {self.stream_uri}>"


@dataclass(frozen=True)
class StreamInterval:
    """A stream between two times. Reads see the samples present when read."""
    stream: Stream
    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        if self.end < self.start:
            raise ValueError("a stream interval must end at or after its start")

    @property
    def stream_uri(self) -> str:
        return self.stream.stream_uri

    def dataframe(self, **options: Any) -> pl.DataFrame:
        """Read the samples in this interval as ``time`` and ``value`` columns."""
        return self.stream.dataframe(start=self.start, end=self.end, **options)

    def __repr__(self) -> str:
        return f"<StreamInterval {self.stream_uri} [{self.start.isoformat()}, {self.end.isoformat()}]>"

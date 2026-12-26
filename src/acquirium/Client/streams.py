"""Handles for one stored stream and for a time range of it."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import polars as pl

from acquirium.internals.timestamps import time_ns
from acquirium.internals.timestamps import to_timestamp as _utc
from acquirium.internals._names import accepts_old_names
from acquirium.internals.models import compute_stream_uri


def _after_ns(value: datetime | str) -> int:
    """UTC nanoseconds just after the microsecond ``value`` names: a half-open
    read up to it includes every sample within that microsecond."""
    return time_ns(_utc(value)) + 1000


def inclusive_bounds(start: datetime | str | None, end: datetime | str | None) -> dict[str, Any]:
    """``timeseries_df`` arguments that read from ``start`` to ``end``,
    inclusive. A string without an offset is UTC; reads are half-open, so
    the read goes up to just after ``end``."""
    return {"start": _utc(start).isoformat() if start is not None else None,
            "end_ns": _after_ns(end) if end is not None else None}


def samples_frame(frame: pl.DataFrame) -> pl.DataFrame:
    """Keep typed value columns intact and expose the timestamp as ``time``."""
    if frame.is_empty() and "ts" not in frame.columns:
        return pl.DataFrame(schema={"time": pl.Datetime("us", "UTC"), "value": pl.Float64})
    columns = ["number", "text"] if "number" in frame.columns else ["value"]
    return frame.select(pl.col("ts").alias("time"), *columns)


@accepts_old_names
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

    @classmethod
    def from_source(cls, source: str, name: str) -> Stream:
        """Identify a stream by its source and name without connecting to a server."""
        return cls(str(compute_stream_uri(source, name)))

    def between(self, start: datetime | str, end: datetime | str) -> "StreamInterval":
        """Select the samples from ``start`` to ``end``, inclusive."""
        return StreamInterval(self, _utc(start), _utc(end))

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
        frame = self._client.timeseries_df(
            self.stream_uri,
            **inclusive_bounds(start, end),
            **({"after": self._after} if self._after is not None else {}),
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
        self._client.correct_unit(self.stream_uri, unit, relabel=relabel)
        if not values:
            return {"ok": True, "nodes": 0}
        # ``unit`` was the only key ``relabel`` applies to.
        return self._client.insert_metadata({node: values})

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

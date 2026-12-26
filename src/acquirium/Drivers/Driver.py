"""Driver lifecycle and observation admission.

Drivers declare streams before sending observations. Polling and event
drivers can buffer individual readings, while file and polling drivers can
submit whole frames. The lifetime of a buffered batch ends when the server
accepts it into the inbox, and the engine publishes it separately.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
import time
import uuid
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable

from rdflib import URIRef

from acquirium.DriverState import DriverState
from acquirium.internals.models import MAX_REQUEST_ROWS, compute_stream_uri
from acquirium.internals._log import timed_debug
from acquirium.internals._names import accepts_old_names, warn_deprecated

logger = logging.getLogger("acquirium.driver")

# How long a driver keeps resending a request refused with HTTP 503 (a full
# inbox, or the engine or its database unavailable). Longer than the client's
# CAPACITY_RETRY_S: a driver has no caller to hand the failure to, and its
# buffer keeps collecting while it waits.
DRIVER_CAPACITY_RETRY_S = 300


class UndeclaredStreamError(ValueError):
    """Raised when observations refer to streams the driver did not declare."""


class DriverBufferFull(RuntimeError):
    """Raised when an ingest driver's in-memory observation buffer is full."""


@dataclass(frozen=True)
class FileBatch:
    """Observations read from one file and the checkpoint after those rows."""

    observations: "pl.DataFrame | None"
    next_cursor: Any


@dataclass(frozen=True)
class _IngestBatch:
    """Rows and callbacks detached for sending under a stable request ID."""

    request_id: str
    rows: list[tuple[str, datetime, str, Any]]
    callbacks: list[Callable[[], None]]


if TYPE_CHECKING:
    import polars as pl

    from acquirium.Client.acquirium import Acquirium


def _value_column(col: "pl.Series") -> "pl.Expr":
    """Keep native column types and preserve Python integers and booleans for the JSON path.

    An Object column containing integers or booleans stays typed when a single
    Arrow dtype cannot carry its values. The upload then uses JSON numbers
    and booleans, and the server stores a boolean by its stream's kind: 1.0
    or 0.0 on a numeric stream, "True" or "False" on a text one.
    """
    import math
    from numbers import Integral
    import polars as pl

    name = col.name
    if col.dtype in (pl.Int128, getattr(pl, "UInt128", None)):
        return pl.lit(pl.Series(name, col.to_list(), dtype=pl.Object))
    if col.dtype.is_numeric() or col.dtype == pl.Boolean:
        return pl.col(name)
    if col.dtype == pl.Object:
        values = col.to_list()
        present = [v for v in values if v is not None]
        if any(isinstance(v, bool) for v in present):
            return pl.col(name)
        integers = [v for v in present if isinstance(v, Integral) and not isinstance(v, bool)]
        if integers:
            if len(integers) == len(present) and all(-(2**63) <= v < 2**63 for v in integers):
                return pl.lit(pl.Series(name, values, dtype=pl.Int64))
            return pl.col(name)
        if present and all(isinstance(v, float) for v in present):
            return pl.lit(pl.Series(name, values, dtype=pl.Float64))
        return pl.col(name).map_elements(
            lambda v: None if isinstance(v, float) and not math.isfinite(v) else str(v),
            return_dtype=pl.Utf8,
        )
    return pl.col(name).cast(pl.Utf8)


def _json_observations(frame: "pl.DataFrame") -> dict:
    """Group mixed values by stream with UTC nanosecond keys and JSON scalars."""
    import math
    from numbers import Integral
    import polars as pl

    streams = {}
    for name, timestamp, value in frame.select("stream_name", pl.col("ts").dt.epoch("ns"), "value").iter_rows():
        if isinstance(value, bool):
            pass
        elif isinstance(value, Integral):
            value = int(value)
        elif isinstance(value, float):
            value = value if math.isfinite(value) else None
        elif value is not None:
            value = str(value)
        streams.setdefault(name, []).append((timestamp, value))
    return streams


@accepts_old_names
class Driver(ABC):
    """Base class for data-collection / processing drivers.

    The server's driver runner calls :meth:`setup` once at startup, then calls
    :meth:`tick` repeatedly, sleeping for ``interval`` seconds between calls.
    Override :meth:`stop` for cleanup when the driver is stopped.

    Example::

        from acquirium.Drivers.Driver import PollingIngestDriver

        class MyDriver(PollingIngestDriver):
            def setup(self):
                self.source_id = "my-source"
                self.declare("temp", value_kind="numeric")

            def read(self):
                self.add("temp", 21.5)

    Run it by listing it under ``[[drivers]]`` in acquirium.toml::

        [[drivers]]
        spec = "my_module:MyDriver"

    then ``acquirium server --config acquirium.toml``, or push it to a running
    server with ``acquirium driver start acquirium.toml``.
    """

    def __init__(self, aq: "Acquirium", config: dict) -> None:
        self.aq = aq
        # Full parsed TOML dict so drivers can read their own config sections.
        self.config = config
        # Persistent state storage
        self.state = self._init_state(config)
        source = config.get("driver", {}).get("source_id")
        self._source_id: str | None = str(source) if source is not None else None

    @property
    def source_id(self) -> str:
        """Default datasource for single-source ingest drivers.

        Multi-source drivers may leave this unset if every observation row
        carries a ``source_id`` column.
        """
        if self._source_id is None:
            raise AttributeError(
                f"{type(self).__name__}.source_id is not set yet. Set "
                "`source_id` under the driver's config, or assign "
                "`self.source_id` in setup() when it has to be derived at "
                "runtime — it is needed by insert_graph, declare, "
                "stream declarations and other source-scoped helpers."
            )
        return self._source_id

    @source_id.setter
    def source_id(self, value: str) -> None:
        self._source_id = value

    def reference_uri(self, stream_name: str) -> URIRef:
        """Return the canonical reference URI for ``self.source_id``/``stream_name``."""
        return compute_stream_uri(self.source_id, stream_name)

    def insert_graph(self, rdf_graph: str, *, format: str = "turtle", replace: bool = False) -> None:
        """Write RDF to this driver's source-owned graph.

        Driver code must not pass a source id manually: this helper always
        uses ``self.source_id``. Multi-source drivers should use the general
        client API only at the narrow point where they select an owner.
        """
        self.aq.insert_graph(
            rdf_graph,
            format=format,
            replace=replace,
            source_id=self.source_id,
        )

    def insert_graph_file(
        self,
        path: str | Path,
        *,
        format: str | None = None,
        replace: bool = False,
    ) -> None:
        """Read an RDF file into this driver's source-owned graph."""
        self.aq.insert_graph_file(
            path,
            format=format,
            replace=replace,
            source_id=self.source_id,
        )

    def sparql_update(self, update: str) -> dict[str, Any]:
        """Apply an update only to this driver's source-owned graph."""
        return self.aq.sparql_update(update, source_id=self.source_id)

    def config_dir(self) -> Path:
        """Return the directory containing the loaded config file, if known."""
        return Path(self.config.get("__config_dir", Path.cwd()))

    def data_dir(self) -> Path:
        """Return the resolved Acquirium data directory.

        Resolved the same way the server resolves its data dir so driver state
        lands *inside* the data dir rather than in a stray ``.acquirium`` next
        to the config file: the ``ACQUIRIUM_DATA_DIR`` env var wins, then
        ``[server] data_dir`` from config (relative paths resolved against the
        config dir), falling back to ``<config_dir>/.acquirium``.
        """
        env_dir = os.getenv("ACQUIRIUM_DATA_DIR")
        if env_dir:
            return Path(env_dir)
        server_dir = self.config.get("server", {}).get("data_dir")
        if server_dir:
            path = Path(server_dir)
            return path if path.is_absolute() else (self.config_dir() / path).resolve()
        return self.config_dir() / ".acquirium"

    def _init_state(self, config: dict) -> DriverState:
        """Initialize persistent state for this driver.

        Derives a unique identifier from the driver config:
        - Uses `driver_id` if provided in config
        - Otherwise derives deterministically from the driver spec

        Args:
            config: The full configuration dictionary.

        Returns:
            A DriverState instance backed by a JSON file.
        """
        # Get driver spec from config (used for deriving identifier)
        driver_section = config.get("driver", {})
        driver_id = driver_section.get("driver_id")

        if driver_id:
            # Use explicit driver_id if provided (sanitize for filesystem)
            identifier = _sanitize_filename(str(driver_id))
        else:
            # Derive from spec hash for stability
            spec = driver_section.get("spec", "")
            if spec:
                # Hash the spec to create a stable identifier
                spec_hash = hashlib.sha256(spec.encode()).hexdigest()[:16]
                # Also include class name for readability
                class_name = self.__class__.__name__
                identifier = f"{_sanitize_filename(class_name)}_{spec_hash}"
            else:
                # Fallback to class name only
                identifier = _sanitize_filename(self.__class__.__name__)

        state_file = self.data_dir() / "drivers" / f"{identifier}.json"
        return DriverState(state_file)

    @abstractmethod
    def setup(self) -> None:
        """One-time initialisation: assign source identity, declare streams, etc.

        Called once before ticking starts.
        """

    @abstractmethod
    def tick(self) -> None:
        """Single driver iteration.

        Polling drivers inherit ``PollingIngestDriver`` and implement ``read``
        or ``collect``. Event drivers inherit ``EventIngestDriver`` and report
        callback values with ``add``.
        """

    def on_graph_change(self) -> None:
        """Called by the runner when the server's source generation advances.

        Override to react to graph mutations (e.g. re-query for new streams).
        Default is a no-op. Never called during setup() — use setup() for
        initial graph queries. Only fired on subsequent changes.
        """

    def stop(self) -> None:
        """Optional cleanup called on shutdown (Ctrl-C or SIGTERM).

        Default is a no-op. Override to quiesce producers and close resources;
        the framework flushes accepted observations after this method returns.
        """

    def health(self) -> dict[str, Any]:
        """Drivers without ingestion have no sources to report by default."""
        return {}

    def _after_setup(self) -> None:
        """Framework hook run after :meth:`setup`; driver authors do not override it."""

    def _shutdown(self) -> None:
        """Framework hook for orderly shutdown; driver authors override :meth:`stop`."""
        self.stop()


def _sanitize_filename(name: str) -> str:
    """Sanitize a string for use as a filename.

    Replaces unsafe characters with underscores.
    """
    unsafe = "<>:" "|?*\\"
    result = name
    for char in unsafe:
        result = result.replace(char, "_")
    # Also replace spaces and other problematic chars
    result = result.strip().replace(" ", "_")
    return result


@accepts_old_names
class IngestDriver(Driver):
    """Driver base for sources that emit canonical timeseries observations.

    Most drivers should report readings one at a time with :meth:`add`; the
    buffered rows are inserted by :meth:`flush`, which the tick lifecycle calls
    for you. Drivers that already hold their data in bulk can instead pass a
    Polars DataFrame to :meth:`insert_observations` directly, with required
    columns ``ts``, ``stream_name``, and ``value``.

    Either way each stream must have a ``source_id``: pass one per observation
    (or include a ``source_id`` column) for multi-source drivers, or set
    ``self.source_id`` as the default for single-source drivers. Declare every
    stream before reporting rows; the platform performs registration and can
    infer an omitted value kind from the first meaningful values.
    """

    #: Hard limit for pending, queued and in-flight observations combined.
    max_buffered_rows: int = 100_000
    # Polling drivers keep one batch until the tick ends. Event drivers
    # also cut batches on the producer side to enforce their row limit.
    flush_rows: int | None = None

    def __init__(self, aq: "Acquirium", config: dict) -> None:
        super().__init__(aq, config)
        # Event drivers add from broker callback threads, so the buffer is
        # guarded even though polling drivers only touch it from the tick.
        self._pending: list[tuple[str, datetime, str, Any]] = []
        # Callbacks waiting for the rows added before them to be accepted.
        self._on_accepted: list[Callable[[], None]] = []
        self._pending_lock = threading.Lock()
        self._flush_lock = threading.Lock()
        # Only the sender removes batches. The head counts against capacity
        # until its last request succeeds, even across a transport failure.
        self._ready: deque[_IngestBatch] = deque()
        self._queued_rows = 0
        self._declaration_lock = threading.Lock()
        # Remember accepted sources until a multi-source delivery finishes.
        # Only the sender for this batch writes its progress.
        self._delivered: dict[str, dict[str, dict]] = {}
        # Process-local evidence only. Event drivers can acknowledge batches
        # from another thread even while the runner is idle.
        self._activity = dict(last_attempt=None, last_success=None, last_write=None,
                              last_error=None, last_rows=None, failing=False,
                              last_write_error=None, write_failing=False)
        self._activity_changed = None
        self._declarations: dict[tuple[str, str], dict[str, Any]] = {}
        self._registered: set[tuple[str, str]] = set()

    def declare(
        self,
        stream_name: str,
        *,
        source_id: str | None = None,
        value_kind: str | None = None,
        property_uri: str | None = None,
        label: str | None = None,
        unit: str | URIRef | None = None,
        quantity_kind: str | URIRef | None = None,
        medium: str | URIRef | None = None,
        substance: str | URIRef | None = None,
        data_source: str | URIRef | None = None,
        properties: dict[Any, Any] | None = None,
    ) -> None:
        """Declare a stream's identity and semantics.

        Idempotent and batched: call it for every stream every time you read a
        source, and it costs nothing after the first. The declaration is written
        to the graph just before the next insert, so streams always exist before
        their observations do.

        A stream declared without ``value_kind`` is numeric; declare
        ``value_kind="text"`` for a stream of words such as states.
        Repeating an identical declaration is a no-op; changing any metadata
        for an existing identity raises an error, even after registration.

        ``source_id`` defaults to the driver's own. Pass it only for drivers
        spanning several datasources, and then pass it consistently: streams are
        identified by the ``(source_id, stream_name)`` pair, matching how their
        observations are identified.
        """
        source = source_id if source_id is not None else self.source_id
        name = str(stream_name)
        if not source or not name:
            raise ValueError("stream declarations require non-empty source_id and stream_name")
        metadata = {
            key: value
            for key, value in {
                "value_kind": value_kind,
                "property_uri": property_uri,
                "label": label,
                "unit": unit,
                "quantity_kind": quantity_kind,
                "medium": medium,
                "substance": substance,
                "data_source": data_source,
                "properties": properties,
            }.items()
            if value is not None
        }
        key = (source, name)
        with self._declaration_lock:
            previous = self._declarations.get(key)
            if previous is None:
                self._declarations[key] = metadata
                return
            if previous != metadata:
                raise ValueError(
                    f"conflicting declaration for stream {key!r}: "
                    f"was {previous!r}, now {metadata!r}"
                )

    def is_declared(self, stream_name: str, *, source_id: str | None = None) -> bool:
        """Return whether this driver has declared the effective stream identity."""
        source = source_id if source_id is not None else self.source_id
        with self._declaration_lock:
            return (source, str(stream_name)) in self._declarations

    def register_declared(self, observations: "pl.DataFrame | None" = None) -> None:
        """Write pending declarations and check *observations* against them.

        Every observed stream must already have been declared.
        """
        observed: set[tuple[str, str]] = set()
        if observations is not None and not observations.is_empty():
            multi = "source_id" in observations.columns
            group = ["source_id", "stream_name"] if multi else ["stream_name"]
            for row in observations.select(group).unique().iter_rows(named=True):
                source = str(row["source_id"]) if multi else self.source_id
                observed.add((source, str(row["stream_name"])))

        with self._declaration_lock:
            missing = sorted(observed - set(self._declarations))
            if missing:
                raise UndeclaredStreamError(
                    "observations contain undeclared streams: "
                    + ", ".join(repr(key) for key in missing)
                )
            specs = {
                key: dict(meta)
                for key, meta in self._declarations.items()
                if key not in self._registered
            }

        if specs:
            self.aq.register_streams([
                {"source_id": source, "stream_name": name, **meta}
                for (source, name), meta in specs.items()
            ])
        with self._declaration_lock:
            self._registered.update(specs)

    def add(
        self,
        stream_name: str,
        value: Any,
        ts: datetime | None = None,
        *,
        source_id: str | None = None,
    ) -> None:
        """Buffer a single observation for insertion.

        ``ts`` defaults to the current UTC time; naive datetimes are read as
        UTC. ``source_id`` defaults to ``self.source_id`` when this method is
        called and only needs passing by drivers spanning several datasources.

        Ticks flush pending observations. Event drivers also send batches
        in the background when a row limit or deadline is reached.
        """
        source = source_id if source_id is not None else self.source_id
        key = (source, str(stream_name))
        with self._declaration_lock:
            if key not in self._declarations:
                raise UndeclaredStreamError(f"observation stream {key!r} was not declared")

        if ts is None:
            ts = datetime.now(timezone.utc)
        elif ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)

        with self._pending_lock:
            if self._buffered_rows() >= self.max_buffered_rows:
                raise DriverBufferFull(
                    f"{type(self).__name__} buffer is full "
                    f"(max_buffered_rows={self.max_buffered_rows})"
                )
            # A busy sender may still be admitting an earlier batch. Cut the
            # full prefix here so its successor gets its own clock and ID.
            if len(self._pending) == self.flush_rows:
                self._queue_pending()
            self._pending.append((source, ts, str(stream_name), value))
            self._pending_changed()

    def when_accepted(self, callback: Callable[[], None]) -> None:
        """Call ``callback`` once the server has accepted every observation
        added before it, from the thread that flushed them.

        Acceptance means the rows are durable in the server's inbox, though not
        yet published. A source that can redeliver, such as a broker, should
        acknowledge its messages here, never on receipt: a driver that dies
        holding unaccepted rows then loses nothing the source cannot resend.
        """
        with self._pending_lock:
            self._on_accepted.append(callback)
            self._pending_changed()

    def _pending_changed(self) -> None:
        """Called under the pending lock after appending a row or callback."""

    def _queue_pending(self) -> None:
        """Freeze the current rows and acknowledgments under the pending lock."""
        if self._pending or self._on_accepted:
            self._ready.append(_IngestBatch(str(uuid.uuid4()), self._pending, self._on_accepted))
            self._queued_rows += len(self._pending)
            self._pending, self._on_accepted = [], []

    def _buffered_rows(self) -> int:
        """Count queued and in-flight rows with the pending lock held."""
        return len(self._pending) + self._queued_rows

    def flush(self) -> dict[str, Any]:
        """Admit all rows buffered at the start of this call, including any retry.

        Concurrent producers can keep adding rows. An error leaves the
        failed batch at the head with the same ID and callbacks. Admission
        is durable but publication can still be pending.
        """
        return self._drain(include_pending=True)

    def _drain(self, *, include_pending: bool) -> dict[str, Any]:
        """Serialize senders and drain a fixed prefix so a tick can finish."""
        result = {"ok": True, "rows_inserted": 0, "receipts": []}
        with self._flush_lock:
            with self._pending_lock:
                if include_pending:
                    self._queue_pending()
                count = len(self._ready)
            # Producers only append to the right. Keep the pending lock
            # out of transport and callback code, which may itself add rows.
            for _ in range(count):
                self._send_batch(self._ready[0], result)
        return result

    def _send_batch(self, batch: _IngestBatch, result: dict[str, Any]) -> None:
        """Retire the active batch after admission and run its callbacks."""
        if batch.rows:
            reply = self.insert_observations(self._pending_frame(batch.rows), request_id=batch.request_id)
            result["rows_inserted"] += reply["rows_inserted"]
            result["receipts"].extend(reply["receipts"])
        with self._pending_lock:
            self._ready.popleft()
            self._queued_rows -= len(batch.rows)
        self._accepted(batch.callbacks)

    def _accepted(self, callbacks: list[Callable[[], None]]) -> None:
        """Run each callback even if an earlier acknowledgment failed."""
        for callback in callbacks:
            try:
                callback()
            except Exception:
                logger.exception("%s: acceptance callback failed", type(self).__name__)

    def _pending_frame(self, rows: list[tuple[str, datetime, str, Any]]) -> "pl.DataFrame":
        """Build the frame without coercing mixed Python values during inference."""
        import polars as pl

        return pl.DataFrame({
            "source_id": pl.Series("source_id", [row[0] for row in rows], dtype=pl.Utf8),
            "ts": pl.Series("ts", [row[1] for row in rows]),
            "stream_name": pl.Series("stream_name", [row[2] for row in rows], dtype=pl.Utf8),
            "value": pl.Series("value", [row[3] for row in rows], dtype=pl.Object),
        })

    def insert_observations(
        self, observations: "pl.DataFrame | None", *, request_id: str | None = None
    ) -> dict[str, Any]:
        """Normalize observations, register their streams, and submit them for admission.

        ``request_id`` is set by :meth:`flush` and identifies the request, so
        a resent one is deduplicated within Escapement's retry window. A frame
        spanning multiple ``source_id`` values makes one insert per source, so
        the identifier is namespaced accordingly. The client splits a large
        frame (a whole file, say) into requests the server accepts.
        """

        with timed_debug(logger, "%s.normalize_observations", self.__class__.__name__):
            df = self.normalize_observations(observations)
        if df.is_empty():
            logger.debug("%s.insert_observations: empty after normalize, skipping", self.__class__.__name__)
            return {"ok": True, "rows_inserted": 0, "receipts": []}

        self.register_declared(df)

        if "source_id" not in df.columns:
            batches = [(self.source_id, df, request_id)]
        else:
            batches = [
                (
                    str(source),
                    source_df.drop("source_id"),
                    f"{request_id}:{source}" if request_id else None,
                )
                for (source,), source_df in df.partition_by("source_id", as_dict=True).items()
            ]

        total, receipts = 0, []
        accepted = self._delivered.setdefault(request_id, {}) if request_id and len(batches) > 1 else {}
        for source, payload, source_request_id in batches:
            if source not in accepted:
                try:
                    reply = self._submit(source, payload, source_request_id or str(uuid.uuid4()))
                except Exception as error:
                    self._write_result(error)
                    raise
                accepted[source] = reply
                self._write_result(None)
            result = accepted[source]
            total += int(result.get("rows_inserted", len(payload)))
            receipts += result["receipts"]
        self._delivered.pop(request_id, None)
        # Drivers return on admission. client.wait(receipts) waits through live evaluation.
        return {"ok": True, "rows_inserted": total, "receipts": receipts}

    def _submit(self, source, payload, request_id):
        """Submit one source under its stable key. Return after durable admission."""
        import polars as pl

        options = dict(request_id=request_id, wait=0, retry_for=DRIVER_CAPACITY_RETRY_S)
        with timed_debug(logger, "%s.submit_observations source=%s rows=%d",
                         self.__class__.__name__, source, len(payload)):
            if payload.schema["value"] == pl.Object:
                result = self.aq.insert_timeseries_batch(source, _json_observations(payload), **options)
            else:
                result = self.aq.insert_timeseries_arrow(source, payload.to_arrow(), **options)
        if not result.get("ok", True):
            raise RuntimeError(f"observation insertion reported failure: {result!r}")
        return result

    def _write_result(self, error):
        """A failed send may already have reached the server. Keep collection status separate."""
        now = datetime.now(timezone.utc).isoformat()
        with self._declaration_lock:
            self._activity["write_failing"] = error is not None
            if error is None:
                self._activity["last_write"] = now
            else:
                self._activity["last_write_error"] = dict(at=now, kind=type(error).__name__)
        if self._activity_changed:
            self._activity_changed()

    def collection_attempt(self):
        """Mark the start of an actual source operation before it can block."""
        with self._declaration_lock:
            self._activity["last_attempt"] = datetime.now(timezone.utc).isoformat()
        if self._activity_changed:
            self._activity_changed()

    def collection_result(self, *, rows=None, error=None):
        """Record contact independently from submission. Keep past errors after recovery."""
        now = datetime.now(timezone.utc).isoformat()
        with self._declaration_lock:
            self._activity["failing"] = error is not None
            if error is None:
                self._activity.update(last_success=now, last_rows=rows)
            else:
                self._activity["last_error"] = dict(at=now, kind=type(error).__name__)

    def health(self) -> dict[str, Any]:
        """Take one consistent copy of the declared sources and activity."""
        with self._declaration_lock:
            sources = {source for source, _ in self._declarations}
            if self._source_id is not None:
                sources.add(self._source_id)
            count = len(self._declarations)
            return {"sources": sorted(sources), "streams": {"total": count, "active": count},
                    "activity": self._activity.copy()}

    def normalize_observations(self, observations: "pl.DataFrame | None") -> "pl.DataFrame":
        """Build the upload frame with UTC timestamps and preserved value types.

        Drop rows missing a stream name or a usable timestamp. The server
        decides which remaining values to store using each stream's kind.
        Mixed or wide integer values may use an Object column for JSON transport.
        """
        import polars as pl

        schema = {
            "ts": pl.Datetime("us", "UTC"),
            "stream_name": pl.Utf8,
            "value": pl.Utf8,
        }
        if observations is None:
            return pl.DataFrame(schema=schema)
        if observations.is_empty():
            if "source_id" in observations.columns:
                schema = {"source_id": pl.Utf8, **schema}
            return pl.DataFrame(schema=schema)

        if "ref_name" in observations.columns and "stream_name" not in observations.columns:
            warn_deprecated("ref_name", "stream_name")
            observations = observations.rename({"ref_name": "stream_name"})
        missing = {"ts", "stream_name", "value"} - set(observations.columns)
        if missing:
            raise ValueError(
                "Observation frames must include columns ts, stream_name, value; "
                f"missing {sorted(missing)}"
            )

        columns = ["ts", "stream_name", "value"]
        if "source_id" in observations.columns:
            columns.insert(0, "source_id")
        df = observations.select(columns).drop_nulls(subset=["ts", "stream_name"])

        exprs = [
            self.to_timestamp(df["ts"]).alias("ts"),
            pl.col("stream_name").cast(pl.Utf8),
            _value_column(df["value"]).alias("value"),
        ]
        if "source_id" in df.columns:
            exprs.insert(0, pl.col("source_id").cast(pl.Utf8))
        return df.with_columns(exprs).drop_nulls(subset=["ts"])

    def to_timestamp(
        self,
        date_or_timestamp: "pl.Series",
        time: "pl.Series | None" = None,
        *,
        date_format: str | None = None,
        timezone: str = "UTC",
        day_first: bool = False,
    ) -> "pl.Series":
        """Convert source timestamp columns using the shared driver helper."""
        from acquirium.internals.timestamps import to_timestamp

        return to_timestamp(
            date_or_timestamp,
            time,
            date_format=date_format,
            timezone=timezone,
            day_first=day_first,
        )

    def _after_setup(self) -> None:
        self.register_declared()

    def _shutdown(self) -> None:
        """Stop the driver and attempt a final flush even when its stop hook fails."""
        stop_error: BaseException | None = None
        try:
            self.stop()
        except BaseException as exc:
            stop_error = exc
        try:
            self.flush()
        except Exception:
            with self._pending_lock:
                unsent = self._buffered_rows()
            logger.exception("%s: final flush failed with %d unsent row(s)", type(self).__name__, unsent)
            raise
        if stop_error is not None:
            raise stop_error


class PollingIngestDriver(IngestDriver):
    """Ingest driver whose data is pulled by the runner on each tick.

    Implement :meth:`read` and report each value with ``self.add(...)``::

        class MyDriver(PollingIngestDriver):
            def read(self):
                self.add("temp", read_sensor())

    Drivers that already hold a tick's worth of data in bulk — a file read, a
    model solve — can implement :meth:`collect` instead and return a frame.
    """

    def __init__(self, aq: "Acquirium", config: dict) -> None:
        super().__init__(aq, config)
        cls = type(self)
        if cls.read is PollingIngestDriver.read and cls.collect is PollingIngestDriver.collect:
            raise TypeError(
                f"{cls.__name__} must implement read() (reporting values with "
                "self.add) or collect() (returning an observation frame)"
            )

    def tick(self) -> None:
        """Retry buffered work, sample once, and send this tick's observations."""
        # Retry any batch retained from a previous failed flush before sampling
        # again; a full retry backlog must not prevent the driver recovering.
        self.flush()
        self._send_collected()
        self.collection_attempt()
        try:
            self.read()
            observations = self.collect()
        except Exception as exc:
            self.collection_result(error=exc)
            raise
        # A hook may skip today's poll altogether. A normal return alone
        # must not clear a prior failure or move the contact time forward.
        if self._pending or observations is not None:
            self.collection_result(rows=len(self._pending) + (0 if observations is None else len(observations)))
        if observations is not None:
            self._collected = (observations, str(uuid.uuid4()))
            self._send_collected()
        self.flush()

    def _send_collected(self) -> None:
        """Send the frame :meth:`collect` returned, keeping it and its
        request ID until accepted: a failed send is retried as it was at the
        next tick, so a lost reply is deduplicated."""
        collected = getattr(self, "_collected", None)
        if collected is None:
            return
        frame, request_id = collected
        self.insert_observations(frame, request_id=request_id)
        self._collected = None

    def read(self) -> None:
        """Sample the source, reporting each value with ``self.add(...)``."""

    def collect(self) -> "pl.DataFrame | None":
        """Return this tick's observations in bulk, or ``None`` when using :meth:`read`."""
        return None


class FileIngestDriver(IngestDriver):
    """Ingest driver that pages through files appearing in a watched directory.

    Configure ``source_id``, ``watch_dir``, and ``glob``, then implement
    :meth:`read`. The framework owns discovery, per-file cursors persisted
    across restarts, stream registration, insertion, and error isolation so one
    unreadable file cannot stall the rest.

    Example::

        class MyDriver(FileIngestDriver):
            def read(self, path, cursor):
                df = pl.read_csv(path, skip_rows_after_header=cursor or 0)
                for column in df.columns:
                    self.declare(column)
                observations = df.unpivot(index="ts", variable_name="stream_name",
                                          value_name="value")
                return FileBatch(observations, (cursor or 0) + len(df))

    Required config keys: ``source_id``, ``watch_dir`` (resolved against the
    config directory), and ``glob`` (one pattern or a list).
    """

    def setup(self) -> None:
        """Adopt and validate the required file-source configuration."""
        cfg = self.config.get("driver", {})
        source_id = self._source_id or cfg.get("source_id")
        if not source_id:
            raise ValueError("file ingest drivers require driver.source_id")
        self.source_id = str(source_id)

        configured_watch_dir = cfg.get("watch_dir")
        if not isinstance(configured_watch_dir, str) or not configured_watch_dir.strip():
            raise ValueError("file ingest drivers require driver.watch_dir")
        watch_dir = Path(configured_watch_dir)
        self.watch_dir = (
            watch_dir if watch_dir.is_absolute()
            else (self.config_dir() / watch_dir).resolve()
        )

        configured_glob = cfg.get("glob")
        if isinstance(configured_glob, str):
            patterns = (configured_glob,)
        elif isinstance(configured_glob, (list, tuple)):
            patterns = tuple(configured_glob)
        else:
            raise ValueError("file ingest drivers require driver.glob as a string or list")
        if not patterns or any(
            not isinstance(pattern, str) or not pattern.strip()
            for pattern in patterns
        ):
            raise ValueError("driver.glob patterns must be non-empty strings")
        self.file_patterns = patterns

    def read(self, path: Path, cursor: Any) -> FileBatch:
        """Return observations from *path* and the next persisted cursor.

        ``cursor`` is whatever this method returned for *path* last time, or
        ``None`` on first sight. It must be JSON-serializable; a row offset,
        byte position, or ISO timestamp are all suitable.

        Observations are a frame of ``ts``, ``stream_name``, ``value``. Return an
        unchanged cursor to signal there was nothing new.
        """
        raise NotImplementedError

    # ------------------------------------------------------------ framework

    def __init__(self, aq: "Acquirium", config: dict) -> None:
        super().__init__(aq, config)
        self._cursors: dict[str, Any] = self.state.get("cursors", {})
        # A page whose insert failed, by file: (cursor, next cursor,
        # observations, request ID). Keep the exact page for retries after
        # a lost reply. A process restart rereads from the saved cursor.
        self._unsent: dict[str, tuple[Any, Any, Any, str]] = {}

    def tick(self) -> None:
        """Read one page from each matching file and checkpoint its cursor."""
        # Declarations made during setup() reach the graph even before any file
        # shows up, so a model's bindings are complete from the first tick.
        self.register_declared()

        for path in sorted({
            match
            for pattern in self.file_patterns
            for match in self.watch_dir.rglob(pattern)
            if match.is_file()
        }):
            key = str(path)
            cursor = self._cursors.get(key)
            unsent = self._unsent.get(key)
            if unsent is not None and unsent[0] == cursor:
                _, next_cursor, observations, request_id = unsent
            else:
                self.collection_attempt()
                try:
                    batch = self.read(path, cursor)
                    if not isinstance(batch, FileBatch):
                        raise TypeError(f"{type(self).__name__}.read() must return FileBatch")
                    observations, next_cursor = batch.observations, batch.next_cursor
                    json.dumps(next_cursor)
                    self.collection_result(rows=0 if observations is None else len(observations))
                except Exception as exc:
                    self.collection_result(error=exc)
                    logger.exception("%s: failed to read %s", type(self).__name__, path.name)
                    continue
                request_id = str(uuid.uuid4())
            if next_cursor == cursor:
                continue

            # A failed insert leaves the cursor at the start of this page,
            # and the page in _unsent for the next tick.
            if observations is not None and not observations.is_empty():
                self._unsent[key] = (cursor, next_cursor, observations, request_id)
                result = self.insert_observations(observations, request_id=request_id)
                if not result.get("ok", False):
                    raise RuntimeError(f"observation insertion failed for {path.name}: {result!r}")
                logger.info(
                    "%s: %s — inserted %d observation(s)",
                    type(self).__name__, path.name, result.get("rows_inserted", 0),
                )

            self._unsent.pop(key, None)
            self._cursors[key] = next_cursor
            self.state.set("cursors", self._cursors)


class EventIngestDriver(IngestDriver):
    """Collect callback observations independently of durable admission.

    A full batch, a quiet period or the oldest pending item's deadline
    wakes the sender. An overlapping send can delay admission, but never
    restarts a pending batch's clock. Ticks also flush partial batches.
    """

    flush_idle: float = 0.02
    flush_delay: float = 0.1
    flush_rows: int = MAX_REQUEST_ROWS
    flush_retry: float = 1.0

    def __init__(self, aq: "Acquirium", config: dict) -> None:
        super().__init__(aq, config)
        options = config.get("driver", {})
        for key in ("flush_delay", "flush_idle"):
            value = options.get(key, getattr(self, key))
            if type(value) not in (int, float) or not 0 < value <= threading.TIMEOUT_MAX:
                raise ValueError(f"driver.{key} must be a positive, finite number of seconds")
            setattr(self, key, float(value))
        self.flush_rows = options.get("flush_rows", self.flush_rows)
        if type(self.flush_rows) is not int or not 1 <= self.flush_rows <= MAX_REQUEST_ROWS:
            raise ValueError(f"driver.flush_rows must be an integer from 1 to {MAX_REQUEST_ROWS}")

        self._changed = threading.Condition(self._pending_lock)
        self._first_pending = self._last_pending = 0.0
        self._stopping = threading.Event()
        self._flusher: threading.Thread | None = None

    def _pending_changed(self) -> None:
        """Start the age clock on first arrival and track the quiet deadline.

        Later arrivals can only postpone the idle timeout, so the sleeping
        sender only needs a wakeup for a new batch or a full one.
        """
        self._last_pending = time.monotonic()
        if len(self._pending) + len(self._on_accepted) == 1:
            self._first_pending = self._last_pending
            self._changed.notify()
        elif len(self._pending) == self.flush_rows:
            self._changed.notify()

    def tick(self) -> None:
        """Send any partial batch even if its timer has not expired."""
        self.flush()

    def _after_setup(self) -> None:
        super()._after_setup()
        self._flusher = threading.Thread(
            target=self._flush_promptly, name=f"{type(self).__name__}-flush", daemon=True,
        )
        self._flusher.start()

    def _flush_promptly(self) -> None:
        """Recheck deadlines under the producer lock after every wake or send."""
        while True:
            with self._changed:
                # Test the stop flag under the same lock as the wait. A
                # shutdown notification must never pass an idle sender.
                if self._stopping.is_set():
                    return
                if self._pending or self._on_accepted:
                    deadline = min(self._first_pending + self.flush_delay,
                                   self._last_pending + self.flush_idle)
                    remaining = deadline - time.monotonic()
                    if len(self._pending) >= self.flush_rows or remaining <= 0:
                        self._queue_pending()
                    elif not self._ready:
                        self._changed.wait(remaining)
                        continue
                elif not self._ready:
                    self._changed.wait()
                    continue
            try:
                # A new partial batch may have arrived after the cut.
                self._drain(include_pending=False)
            except Exception:
                logger.warning("%s: flush failed; retrying", type(self).__name__, exc_info=True)
                self._stopping.wait(self.flush_retry)

    def _shutdown(self) -> None:
        """Join the background flusher before running the driver's final flush."""
        with self._changed:
            self._stopping.set()
            self._changed.notify()
        if self._flusher is not None:
            self._flusher.join()
        super()._shutdown()

"""Stream deletion records and the write gate they hold.

A durable record blocks registration and writes until retirement finishes.
The gate counts writes already in flight so deletion can drain them before
removing the registration. A failed step keeps the gate closed for retry.

Completed records answer retries by request ID. They never reserve a name.
The same stream URI may now refer to a different physical stream.

The records are few (one per deletion), so all of them are held in memory
and the table is read once, at startup, before the server accepts writes.
"""
from __future__ import annotations

import threading
from collections import Counter
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from typing import Iterable, Iterator

from acquirium.Storage.ledger import sql_timestamp
from acquirium.Storage.metadata_outbox import execute
from acquirium.Storage.migrations import Migration, migrate

DELETING, FAILED, DELETED = "deleting", "failed", "deleted"
#: A deletion refused before it changed anything; kept as the request's answer.
WITHDRAWN = "withdrawn"
#: Statuses that block writes and registration of the stream.
ACTIVE = frozenset({DELETING, FAILED})
#: The steps of a deletion, in order; ``step`` names the last one finished.
STEPS = ("blocked", "graph", "plan", "retired")

_COLUMNS = (
    "request_id", "stream_uri", "source_id", "stream_name", "status", "step",
    "engine_id", "error", "revision", "requested_at", "deleted_at",
)


def _create(conn) -> None:
    conn.execute("""
        CREATE TABLE stream_deletions (
            request_id VARCHAR PRIMARY KEY,
            stream_uri VARCHAR NOT NULL,
            source_id VARCHAR NOT NULL,
            stream_name VARCHAR NOT NULL,
            status VARCHAR NOT NULL,
            step VARCHAR NOT NULL,
            engine_id BIGINT,
            error VARCHAR,
            revision BIGINT NOT NULL,
            requested_at TIMESTAMP NOT NULL,
            deleted_at TIMESTAMP
        )
    """)


def _aliases(conn) -> None:
    """Bind additional request IDs to the one deletion they continued."""
    conn.execute("""
        CREATE TABLE stream_deletion_aliases (
            request_id VARCHAR PRIMARY KEY,
            deletion_id VARCHAR NOT NULL
        )
    """)


@dataclass(frozen=True)
class Deletion:
    """One deletion request and how far it got.

    ``engine_id`` is the Escapement stream ID the deletion retires, as
    ``Snapshot.describe`` reported it once earlier writes were applied;
    ``None`` for a registration that was never written. A retry carries
    this ID through every step, so it can never retire a later stream that
    reused the name.
    """

    request_id: str
    stream_uri: str
    source_id: str
    stream_name: str
    status: str
    step: str
    engine_id: int | None
    error: str | None
    revision: int
    requested_at: datetime
    deleted_at: datetime | None = None

    @property
    def active(self) -> bool:
        return self.status in ACTIVE

    def to_dict(self) -> dict:
        """The record as JSON values, with times in ISO 8601 UTC."""
        out = asdict(self)
        for key in ("requested_at", "deleted_at"):
            value = out[key]
            out[key] = value.replace(tzinfo=timezone.utc).isoformat() if value is not None else None
        return out


class StreamDeleting(Exception):
    """An unfinished deletion blocks the entire batch until retry."""

    def __init__(self, deletions):
        super().__init__(f"streams are being deleted; retry later: {_names(deletions)}")
        self.deletions = deletions

    def detail(self) -> dict:
        return {"error": "stream_deleting", "message": str(self), "streams": [
            {"source_id": d.source_id, "stream_name": d.stream_name, "stream_uri": d.stream_uri,
             "status": d.status, "request_id": d.request_id} for d in self.deletions
        ]}


class UnregisteredStream(ValueError):
    """A producer must register the stream before submitting this batch."""


def _names(deletions: Iterable[Deletion]) -> str:
    return ", ".join(f"{d.source_id}/{d.stream_name}" for d in deletions)


class StreamLifecycle:
    """Deletion records in the ledger, mirrored in memory, and the write gate.

    Transitions and the gate share one condition: a transition that
    activates a record blocks every ``admitting`` call that starts after
    it, and ``drain`` waits on the same condition for those already in.
    Ledger writes happen under that condition too, so memory never runs
    ahead of what a restart would load.
    """

    def __init__(self, ledger):
        self._ledger = ledger
        with ledger._lock, ledger._write_conn() as conn:
            migrate(conn, backend=ledger.backend, component="stream_lifecycle",
                    migrations=(Migration(1, "stream_deletions", _create),
                                Migration(2, "stream_deletion_aliases", _aliases)))
        with ledger._own_conn() as conn:
            rows = execute(conn, f"SELECT {', '.join(_COLUMNS)} FROM stream_deletions").fetchall()
            self._aliases = dict(execute(conn, "SELECT request_id, deletion_id FROM stream_deletion_aliases").fetchall())
        self._records: dict[str, Deletion] = {}
        self._active: dict[str, Deletion] = {}
        for row in rows:
            record = Deletion(**dict(zip(_COLUMNS, row)))
            self._records[record.request_id] = record
            if record.active:
                self._active[record.stream_uri] = record
        self.revision = max((record.revision for record in self._records.values()), default=0)
        self._cond = threading.Condition()
        self._inflight: Counter[str] = Counter()
        # Streams a unit correction holds: their writes wait (``holding``).
        self._held: Counter[str] = Counter()

    # ----- reads -----

    def get(self, request_id: str) -> Deletion | None:
        with self._cond:
            return self._records.get(self._aliases.get(request_id, request_id))

    def remember(self, request_id: str, record: Deletion) -> None:
        """Bind a retry to the request it resumed."""
        with self._cond:
            with self._ledger._lock, self._ledger._write_conn() as conn:
                execute(conn, "INSERT INTO stream_deletion_aliases VALUES (?, ?)",
                        [request_id, record.request_id])
            self._aliases[request_id] = record.request_id

    def active(self, stream_uri: str) -> Deletion | None:
        """The stream's deletion that blocks it, if any."""
        with self._cond:
            return self._active.get(stream_uri)

    def blocked(self) -> tuple[set[str], set[str]]:
        """Return in-flight deletions and names that may have been registered again."""
        with self._cond:
            return set(self._active), {r.stream_uri for r in self._records.values() if r.status == DELETED}

    def completed(self, stream_uri: str) -> int:
        """How many deletions of this reference completed. A registration
        made after one of them is a different stream, even if never written,
        so a preview records this count as part of the identity it shows."""
        with self._cond:
            return sum(1 for record in self._records.values()
                       if record.stream_uri == stream_uri and record.status == DELETED)

    def listing(self, *, source_id: str | None = None) -> list[Deletion]:
        """Return pending and completed requests, newest first."""
        with self._cond:
            records = [record for record in self._records.values()
                       if record.status != WITHDRAWN and (source_id is None or record.source_id == source_id)]
        return sorted(records, key=lambda record: record.requested_at, reverse=True)

    def unfinished(self) -> list[Deletion]:
        """Snapshot the requests still holding a write gate."""
        with self._cond:
            return list(self._active.values())

    def _check(self, refs: Iterable[str]) -> None:
        held = [self._active[ref] for ref in sorted(self._active.keys() & set(refs))]
        if held:
            raise StreamDeleting(held)

    @contextmanager
    def admitting(self, refs: Iterable[str]) -> Iterator[None]:
        """Admit a write of ``refs``, or raise
        ``StreamDeleting``. Hold the context until the engine accepted the
        request (or refused it), so ``drain`` covers it."""
        refs = set(refs)
        with self._cond:
            # A unit correction is deciding whether these streams have
            # readings: this write comes after it.
            self._cond.wait_for(lambda: not any(self._held[ref] > 0 for ref in refs))
            self._check(refs)
            self._inflight.update(refs)
        try:
            yield
        finally:
            with self._cond:
                self._inflight.subtract(refs)
                self._cond.notify_all()

    @contextmanager
    def holding(self, refs: Iterable[str], timeout: float = 30.0) -> Iterator[None]:
        """Hold writes of ``refs`` for the duration of the context: writes
        that start meanwhile wait, and writes already admitted reach the
        engine before the context is entered. A unit correction checks for
        stored readings and writes the graph inside it, so a concurrent first
        reading is either seen by the check or written after the correction.
        Raises ``TimeoutError`` if admitted writes do not finish in time.
        """
        refs = set(refs)
        with self._cond:
            self._held.update(refs)
        try:
            with self._cond:
                if not self._cond.wait_for(lambda: all(self._inflight[ref] <= 0 for ref in refs), timeout):
                    raise TimeoutError(f"writes to {len(refs)} stream(s) did not finish within {timeout:g} s")
            yield
        finally:
            with self._cond:
                self._held.subtract(refs)
                self._cond.notify_all()

    def check_registration(self, refs: Iterable[str]) -> None:
        """Refuse to register streams a deletion holds. Registration runs
        under the semantic lock, which deletion takes to begin, so no
        registration is ever in flight across the block."""
        with self._cond:
            self._check(refs)

    def drain(self, stream_uri: str, timeout: float) -> None:
        """Wait until no admitted write of ``stream_uri`` is still on its way
        to the engine. Call after the stream's record is active."""
        with self._cond:
            if not self._cond.wait_for(lambda: self._inflight[stream_uri] <= 0, timeout):
                raise TimeoutError(f"writes to {stream_uri} did not finish within {timeout:g} s")

    # ----- transitions -----

    def _write(self, record: Deletion, *, insert: bool) -> Deletion:
        """Persist ``record`` with the next revision and mirror it. Call with
        the condition held."""
        record = replace(record, revision=self.revision + 1)
        values = [getattr(record, column) for column in _COLUMNS]
        values = [sql_timestamp(v) if isinstance(v, datetime) else v for v in values]
        with self._ledger._lock, self._ledger._write_conn() as conn:
            if insert:
                execute(conn, f"INSERT INTO stream_deletions ({', '.join(_COLUMNS)}) "
                              f"VALUES ({', '.join('?' for _ in _COLUMNS)})", values)
            else:
                assignments = ", ".join(f"{column}=?" for column in _COLUMNS[1:])
                execute(conn, f"UPDATE stream_deletions SET {assignments} WHERE request_id=?",
                        [*values[1:], record.request_id])
        self.revision = record.revision
        self._records[record.request_id] = record
        if record.active:
            self._active[record.stream_uri] = record
        elif self._active.get(record.stream_uri, record).request_id == record.request_id:
            self._active.pop(record.stream_uri, None)
        self._cond.notify_all()
        return record

    def begin(self, *, request_id: str, stream_uri: str, source_id: str, stream_name: str,
              engine_id: int | None) -> Deletion:
        """Record a new deletion as ``deleting`` and block the stream. The
        row commits before this returns, so a restart restores the block."""
        with self._cond:
            if request_id in self._records or request_id in self._aliases:
                raise ValueError(f"deletion request {request_id!r} already exists")
            if stream_uri in self._active:
                raise ValueError(f"stream {source_id}/{stream_name} already has an active deletion")
            record = Deletion(
                request_id=request_id, stream_uri=stream_uri, source_id=source_id,
                stream_name=stream_name, status=DELETING, step=STEPS[0], engine_id=engine_id,
                error=None, revision=0, requested_at=datetime.now(timezone.utc).replace(tzinfo=None),
            )
            return self._write(record, insert=True)

    def update(self, record: Deletion, **changes) -> Deletion:
        """Persist changes to an existing record and return the new one."""
        with self._cond:
            current = self._records[record.request_id]
            return self._write(replace(current, **changes), insert=False)

    def withdraw(self, record: Deletion, reason: str) -> Deletion:
        """Lift the block of a deletion that changed nothing, because the
        identity check right after the block refused it. The row stays, as
        ``withdrawn`` with the reason, so a resend gets the same answer and
        revisions keep growing across restarts."""
        return self.update(record, status=WITHDRAWN, error=reason)

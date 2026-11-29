"""Durable stream catalogs referenced by Escapement's published epochs."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from functools import lru_cache
from hashlib import sha256
from pathlib import Path
from threading import Lock

from escapement import Capacity, Closed, Fault, Refused

from acquirium.internals.atomic_file import sync_directory, write_atomic


class StreamCatalogs:
    """Store each canonical catalog once, before its publication is admitted."""

    def __init__(self, directory: Path):
        self.directory = directory / "stream-catalogs"

    def create_directory(self) -> None:
        """Create the catalog directory before writing durable state inside it."""
        try:
            self.directory.mkdir()
        except FileExistsError:
            pass
        else:
            sync_directory(self.directory.parent)

    def stage(self, catalog: dict) -> str:
        """Return the revision after its contents and directory entry are durable."""
        data = json.dumps(catalog, sort_keys=True, separators=(",", ":")).encode()
        revision = sha256(data).hexdigest()
        self.create_directory()
        path = self.directory / f"{revision}.json"
        if not path.exists():
            write_atomic(path, data)
        return revision

    @lru_cache(maxsize=8)
    def load(self, revision: str) -> dict:
        """Read a published revision and fail on missing or altered metadata."""
        if len(revision) != 64 or any(char not in "0123456789abcdef" for char in revision):
            raise RuntimeError("invalid stream catalog revision")
        data = (self.directory / f"{revision}.json").read_bytes()
        if sha256(data).hexdigest() != revision:
            raise RuntimeError(f"stream catalog {revision} has changed")
        return json.loads(data)


class CatalogHistory:
    """Bind catalog revisions to Escapement receipts on engines without catalog publication.

    A snapshot's applied sequence selects the last catalog request it includes.
    Before admission we save the request for recovery. Hold the lock through
    receipt recording so a reader cannot use an epoch with an unrecorded cut.
    """

    def __init__(self, path: Path):
        self.path = path
        self._lock = Lock()
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.execute("CREATE TABLE IF NOT EXISTS cuts (seq INTEGER PRIMARY KEY, revision TEXT NOT NULL)")
            conn.execute("""CREATE TABLE IF NOT EXISTS pending (
                slot INTEGER PRIMARY KEY CHECK (slot = 1), revision TEXT NOT NULL,
                operation TEXT NOT NULL, source TEXT, request_id TEXT NOT NULL,
                payload BLOB NOT NULL, deletes TEXT
            )""")
            self.pending = conn.execute("SELECT 1 FROM pending").fetchone() is not None

    def revision_at(self, sequence: int) -> str | None:
        """Return the catalog at the snapshot's applied sequence."""
        with self._lock, closing(sqlite3.connect(self.path)) as conn:
            if self.pending:
                raise Fault("catalog publication is awaiting recovery")
            row = conn.execute("SELECT revision FROM cuts WHERE seq <= ? ORDER BY seq DESC LIMIT 1",
                               (sequence,)).fetchone()
        return None if row is None else row[0]

    def admit(self, revision, request, replay):
        """Journal one request, then record its receipt before releasing readers."""
        with self._lock, closing(sqlite3.connect(self.path)) as conn:
            with conn:
                conn.execute("INSERT INTO pending VALUES (1, ?, ?, ?, ?, ?, ?)", (revision, *request))
            self.pending = True
            try:
                return self._record(conn, revision, request, replay)
            except (Capacity, Closed, Refused):
                # Definite refusals never enter the inbox. Ambiguous failures
                # retain their request so recovery can get the original receipt.
                with conn:
                    conn.execute("DELETE FROM pending")
                self.pending = False
                raise

    def recover(self, replay) -> None:
        """Resolve an interrupted admission using its original engine request ID."""
        with self._lock, closing(sqlite3.connect(self.path)) as conn:
            row = conn.execute("SELECT revision, operation, source, request_id, payload, deletes FROM pending").fetchone()
            if row is not None:
                self._record(conn, row[0], row[1:], replay)

    def _record(self, conn, revision, request, replay):
        receipt = replay(*request)
        with conn:
            # A retry received after another catalog transition must never
            # insert a new revision at an earlier sequence.
            conn.execute("""INSERT INTO cuts SELECT ?, ?
                         WHERE ? > COALESCE((SELECT MAX(seq) FROM cuts), -1)""",
                         (receipt.sequence, revision, receipt.sequence))
            conn.execute("DELETE FROM pending")
        self.pending = False
        return receipt

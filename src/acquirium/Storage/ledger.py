"""SQL storage for experiment records, in DuckDB or PostgreSQL.

Experiments keep their templates, variables, runs, observations, artifact
bytes, and graph-metadata outbox here. Their time-series samples live in
Escapement like every other stream; ``samples`` is where a ledger sends them.

A ledger exposes the connection protocol the experiment code uses: ``_lock``
serializes writers, ``_write_conn()`` yields a connection inside a transaction
(call it with ``_lock`` held), and ``_own_conn()`` yields an autocommit
connection for reads and DDL. ``backend`` names its SQL dialect for
``migrate``.
"""
from __future__ import annotations

import threading
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any


def sql_timestamp(value: datetime | str) -> datetime:
    """``value`` as the naive UTC datetime both ledgers keep in TIMESTAMP
    columns. A value without a zone is taken as UTC; text is parsed as
    ``acquirium.to_timestamp`` does."""
    from acquirium.internals.timestamps import to_timestamp

    return to_timestamp(value).replace(tzinfo=None)

# Dropped by ``recreate``, dependents first.
LEDGER_TABLES = (
    "acquirium_logs",
    "stream_deletion_aliases",
    "stream_deletions",
    "experiment_observation_accepted",
    "experiment_recordings",
    "experiment_metadata_outbox",
    "experiment_metadata_state",
    "experiment_observations",
    "experiment_artifacts",
    "experiment_artifact_chunks",
    "experiment_runs",
    "experiment_variables",
    "experiment_templates",
    "experiment_streams",
    "schema_migrations",
)


def is_postgres(location: str | Path) -> bool:
    return str(location).startswith(("postgres://", "postgresql://"))


def open_ledger(location: str | Path, *, samples: Any = None, recreate: bool = False):
    """Open a ledger at a DuckDB path or PostgreSQL URL.

    ``recreate`` drops the component tables on open. Each component then
    initializes its own schema when it first uses the ledger.
    """
    if is_postgres(location):
        return PostgresLedger(str(location), samples=samples, recreate=recreate)
    return DuckDBLedger(location, samples=samples, recreate=recreate)


class _Ledger:
    """The connection protocol both backends share; each supplies
    ``_connect()`` and ``_write_conn()``."""

    def __init__(self, *, samples: Any) -> None:
        self.samples = samples
        self._lock = threading.Lock()

    @contextmanager
    def _own_conn(self):
        """Borrow a separate autocommit connection for reads and schema setup."""
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    def _drop_tables(self, suffix: str = "") -> None:
        with self._lock, self._own_conn() as conn:
            for table in LEDGER_TABLES:
                conn.execute(f"DROP TABLE IF EXISTS {table}{suffix}")


class DuckDBLedger(_Ledger):
    backend = "duckdb"

    def __init__(self, path: str | Path, *, samples: Any = None, recreate: bool = False) -> None:
        import duckdb

        super().__init__(samples=samples)
        self._duckdb = duckdb
        self.db_path = Path(path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        # Held open so per-operation connections attach to a cached database
        # instead of reopening the file.
        self._anchor_conn = duckdb.connect(str(self.db_path))
        if recreate:
            self._drop_tables()

    def _connect(self):
        return self._duckdb.connect(str(self.db_path))

    @contextmanager
    def _write_conn(self):
        """Yield a fresh connection in a write transaction. Caller holds ``_lock``."""
        conn = self._connect()
        try:
            conn.begin()
            try:
                yield conn
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
        finally:
            conn.close()

    def close(self) -> None:
        self._anchor_conn.close()


class PostgresLedger(_Ledger):
    backend = "postgres"

    def __init__(self, dsn: str, *, samples: Any = None, recreate: bool = False) -> None:
        import psycopg

        super().__init__(samples=samples)
        self._psycopg = psycopg
        self.dsn = dsn
        # Writes share one connection so a transaction governs every statement.
        self.conn = psycopg.connect(dsn, autocommit=True)
        if recreate:
            self._drop_tables(" CASCADE")

    def _connect(self):
        return self._psycopg.connect(self.dsn, autocommit=True)

    @contextmanager
    def _write_conn(self):
        """Yield the shared connection in a write transaction. Caller holds ``_lock``."""
        with self.conn.transaction():
            yield self.conn

    def close(self) -> None:
        self.conn.close()

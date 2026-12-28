---
title: Storage migrations
---

## Escapement readings

If your readings use an older storage format, keep the original data
directory intact and start Acquirium with a fresh directory. This release
cannot open, upgrade or copy those readings.

When both servers use the Escapement 0.5 storage format, you can
[copy stored readings](copy-readings.md) with `acquirium migrate`.

## SQL schemas

The experiment ledger and the logbook keep their tables in SQL. The shared
runner in `src/acquirium/Storage/migrations.py` records each applied
migration in `schema_migrations`, keyed by component and version, so each
component has its own version sequence. The experiment ledger's version 1
creates its whole schema. Ledgers from releases before it are not upgraded.

To change a schema:

1. Append a `Migration` with the next consecutive version and a descriptive name
   to that component's migration list. Keep applied versions unchanged.
2. Supply SQL statements, or an upgrade function when the backend needs schema
   inspection or a table rebuild. Keep database work on the supplied connection.
3. Run the migration before creating views or indexes that depend on its changes.
4. Add contract tests for a populated previous schema, repeated opening, and new
   writes after upgrade on both backends.

The caller holds the store's writer lock and runs the pending migrations and
ledger inserts in one transaction. PostgreSQL also takes a transaction-scoped
advisory lock to serialize migration runners across workers in the same schema.
Failures roll back schema changes and migration history together. Opening a
schema with unknown migration versions or changed names raises an error.
`recreate=True` resets the migration history along with the managed tables.

## Experiment metadata delivery

The next metadata read delivers the outbox. Entries are removed only after their
graph update and source flush succeed; retries do not re-resolve saved units. Backups must retain
both the SQL ledger and its authoritative graph. SQL alone can recover pending
updates, but cannot reconstruct metadata whose updates were already acknowledged.
The experiment ledger runs only inside the server, against the server's graph;
clients reach it through `aq.init()`.

Pending edits are applied in ledger order. A graph clear waits for earlier
edits to finish. After a restart, the server checks the graph generation
before delivering pending changes. Restore the matching graph backup if
acknowledged data is missing.

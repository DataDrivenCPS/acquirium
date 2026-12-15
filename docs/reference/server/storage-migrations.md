---
title: Storage migrations
---

## Escapement readings

Layout 10 requires a new readings directory. Follow the
[directory migration rehearsal](layout10-rehearsal.md) to copy published
values through the API and verify the result. Preserve the old store
with its matching binary for rollback and access to prior epochs.

## Historical SQL migrations

The following describes the older SQL tables. It does not upgrade an
Escapement file to the directory layout.
The shared runner in `src/acquirium/Storage/migrations.py` records each applied
migration in `schema_migrations`, keyed by component and version. Timeseries
and experiment schemas have independent version sequences.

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

The first migrations also adopt databases upgraded before this ledger existed.
For DuckDB, adding the constrained publication columns to a populated table
requires rebuilding that table inside the migration transaction. Existing
samples and reference IDs are retained; allow space for the replacement table
when upgrading a large database. Subsequent openings skip this migration.

DuckDB timeseries schema version 2 removes the `UNIQUE (ref_id, ts)` constraint
from `timeseries`. DuckDB cannot drop a constraint in place, so a table that
still has it is rebuilt the same way. A table created without the constraint
is left as is.

The next timeseries schema version (3 on DuckDB, 2 on Timescale) renames the
`ref` and `point` names to `stream` and `property`: the `ref_ids` table becomes
`stream_ids`, and the `ref_id`, `ref_uri`, `ref_name` and `point_uri` columns
become `stream_id`, `stream_uri`, `stream_name` and `property_uri` in
`timeseries`, `streams`, `logs`, `stream_resets` and `materialization_lineage`.
The columns are renamed in place and no rows are copied. DuckDB cannot alter a
table that has secondary indexes, so they are dropped and recreated when the
store opens. Index names are unchanged. Experiment schema version 4 renames
`experiment_observations.ref_uri` to `stream_uri` the same way.

Experiment schema version 2 moves variable, run, and annotation metadata to the
graph. It first converts existing SQL snapshots and pinned resolutions into
resolved outbox operations in the schema transaction, then removes the snapshot
columns, annotation metadata payloads, and the resolution table. A failed
conversion rolls back the migration. Existing observations, IDs, sample ranges,
and artifact associations are retained.

The next metadata read delivers the outbox. Entries are removed only after their
graph update and source flush succeed; retries do not re-resolve saved units. Backups must retain
both the SQL ledger and its authoritative graph. SQL alone can recover pending
updates, but cannot reconstruct metadata whose updates were already acknowledged.
The experiment ledger runs only inside the server, against the server's graph;
clients reach it through `aq.init()`.

Experiment schema version 3 adds a declaration format and scheduled delivery
frontier to the existing outbox state. Before normalized reads, the metadata
component checks the graph generation and drains older operations. It reads
complete variable documents outside the SQL writer transaction, while holding
the shared metadata delivery lock. Known semantic, index, and source fields
stay explicit. Namespaced JSON is preserved; other descriptive fields move
under `metadata`. Identical duplicates merge. Conflicting duplicates abort
before scheduling any normalized mutation and identify fields requiring repair.
For legacy SQL snapshots this check also precedes schema conversion, preserving
the original data if repair is needed.

Explicit metadata-source overrides are normalized in their own graph; semantic
assertions remain in their original sources. Existing semantic RDF terms are reused without a resolver, and original or
unresolved spellings remain in documents. Resolved projection changes and a
scheduled frontier commit atomically in SQL. The format is marked delivered
only after graph flush and acknowledgment reach that frontier. A restart
replays pending changes before returning normalized declarations. Pending
older outbox formats remain readable. Missing acknowledged graphs require
restoring the matching graph backup; pending new updates cannot replace it.

Experiment recordings use connection-scoped stream and revision primitives to
commit samples, stream identities, artifacts, observations, and graph intent
in one SQL transaction. Outbox events may target a run-owned source graph;
older events retain the experiment graph as their default target. Source
clears are ordering barriers. Delivery does not perform another SQL reference
registration. Artifact bytes are stored in the SQL store, content-addressed
and split into chunks, so they commit and delete with the rows that reference
them. Deletion and clearing retain recovery for samples orphaned by older
versions.

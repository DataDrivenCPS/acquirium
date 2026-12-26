---
title: Storage upgrades and backups
---

## Choose the upgrade path

Start with `acquirium --version` in the destination environment. Check the
server's versions and storage information with `acquirium doctor`. The
format number in the diagnostic output identifies how the data was stored.
A matching package version alone does not establish compatibility.

| Goal | Procedure |
|---|---|
| Test an upgrade with all local state | Open a restored copy using the destination software. Keep the original closed and unchanged. |
| Move registered source readings to a fresh server | Use the destination release's [copy command](copy-readings.md). Both servers must use the Escapement 0.5 storage format. |
| The source uses an earlier storage format | Keep the source installation and data together. This release cannot open or migrate the old store. Start a fresh directory for new data. |

## Backup and restore

1. Block new writes from clients, drivers and actors. Stop automated restarts.
   Wait for `accepted` and `applied` in `GET /engine/status` to match and
   check for faults. Save the configuration, application files, environment
   and the last accepted sequence. Stop the server cleanly.
2. Back up the entire **closed** data directory. Include the graph, the
   Escapement catalog and all reading segments, the experiment ledger,
   actor checkpoints, driver state and any separately configured paths.
   Back up an external PostgreSQL ledger at the same write boundary.
3. Restore into a separate directory. Point every external path and ledger
   setting at its restored copy. Use a loopback address, isolate the server
   from external devices and prevent scheduled callbacks from causing
   external effects. Leave `recreate` off. The server applies the configured
   declarations on startup, so keep required declarations and modules with
   the copy. Removing an actor from the configuration deletes its checkpoint.
4. Check startup and [installation outcomes](../transforms/deploying.md#installation-outcomes).
   Compare stream identities, counts, typed samples and representative
   derived values. Check graph queries and experiment records separately.
   Restart the restored server and repeat the checks before trusting the backup.

## Rehearse a reading copy

For a local rehearsal, use a restored source with only registered raw
streams and an empty destination. This example assumes all state was
under the default data directory and no managed processes are configured.
In a fresh directory, restore the closed source as `source/`. Save
`source.toml` alongside it.

```toml
[server]
host = "127.0.0.1"
port = 8000
data_dir = "source"
exact_only = true
```

Save a second file as `destination.toml` with port `8001` and
`data_dir = "destination"`. Start each in a separate terminal. Use the
original environment for the source and the destination environment for
the second server.

```sh
acquirium server -c source.toml
```

```sh
acquirium server -c destination.toml
```

In a third terminal, use the **destination** environment. Keep external
writes blocked throughout the rehearsal.

```sh
acquirium migrate --from source.toml --to destination.toml --dry-run
acquirium migrate --from source.toml --to destination.toml
acquirium migrate --from source.toml --to destination.toml
```

Review the counts and conflicts before the first copy. The final run should
verify the same readings with no gaps to fill. Verify a known numeric and
text value at their original timestamps. The [copy reference](copy-readings.md)
explains conflict policies, what is excluded, and how to resume after an
interruption. A copy of readings alone cannot restore a deployment.

## Cutover and rollback

Keep the source fenced while validating the destination. Confirm that
pending copies have finished, required calculations have caught up and
the intended actors are healthy. Choose one writable server and point
writers at it only after the checks pass.

Before any new destination writes, stop the destination and reopen the
unchanged source with its original software and configuration to roll back.
Once a destination write could have been accepted, including one whose
response timed out, the source is stale. Fence both sides. Returning to
the source requires a complete record of every accepted change in order,
including request IDs, payloads, replacements and deletions. Replay and
verify those changes before reopening writes. If the sequence is uncertain
or includes state you cannot reproduce, keep writes blocked and recover
the destination.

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

The outbox records each update's declaration format and a scheduled delivery
frontier. Before normalized reads, the metadata
component checks the graph generation and drains older operations. It reads
complete variable documents outside the SQL writer transaction, while holding
the shared metadata delivery lock. Known semantic, index, and source fields
stay explicit. Namespaced JSON is preserved; other descriptive fields move
under `metadata`. Identical duplicates merge. Conflicting duplicates abort
before scheduling any normalized mutation and identify fields requiring repair.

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

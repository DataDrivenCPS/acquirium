---
title: Storage upgrades and backups
---

(move-to-escapement)=
## Start with fresh storage

Escapement 0.4 uses layout 8. Use fresh storage when moving from an earlier
Escapement release (layouts 4 through 7) or a pre-Escapement backend.
Keep the old installation and stores for access to historical epochs and
experiment runs.

For a new installation, begin at step 2.

1. Stop the old server. Back up its configuration, data directory, and any
   graph or databases stored elsewhere.
2. In the new configuration, set `data_dir` to an unused path, such as
   `.acquirium-escapement`, and leave `recreate = false`. If you set
   `graph_path`, `engine_path`, or
   `experiments_path` explicitly, give them new locations too. A fresh
   PostgreSQL deployment should use a new database.
3. Remove the old `timeseries_backend`, `duckdb_path`, and `pg_dsn` settings
   if present. If you set them through the server's environment, remove
   `ACQUIRIUM_TIMESERIES_BACKEND`, `ACQUIRIUM_DUCKDB_PATH`, or `PG_DSN` there.
4. [Start the server with the new configuration](cli.md#acquirium-server).
   Load the plant model. If you want to carry over old readings,
   [copy them before starting ingestion](#copy-legacy-readings). Verify that
   you can read a sample before deploying soft sensors.

Use the old Acquirium version to read historical records from its original
stores or a backup.

```{warning}
`recreate = true` erases the configured data directory and clears the
experiment database, including one configured outside that directory.
Use a new path when moving to Escapement.
```

## Copy legacy readings

`acquirium migrate` copies registered raw streams and their current stored
readings between two running servers. The legacy server uses the backend in
its own configuration. The command reads its HTTP API and writes through
the destination Escapement server's ingest API. The source can run an older
Escapement release or a pre-Escapement release such as Acquirium v0.4.1.

1. Start the source using the Acquirium release that last wrote its storage.
   Pause ingestion. If it uses Escapement, wait for its accepted writes
   to publish before copying. To copy from a backup, point a copy of
   the legacy configuration at the backup and remove its `[[drivers]]`
   and `[[transforms]]` entries before starting it.
2. Use a separate TOML file for the destination server. Use fresh storage
   when the release requires a new Escapement layout. To resume a copy,
   you can reuse a destination that already has live readings. Give the
   servers different ports, such as `8000` and `8001` on the same machine.
   Pause destination ingestion and keep transforms uninstalled until verification
   finishes.
3. In the Escapement environment, check the endpoints and row counts first.
   Then run the copy.

```sh
acquirium migrate --from legacy.toml --to escapement.toml --dry-run
acquirium migrate --from legacy.toml --to escapement.toml
```

Use `--workers 4` to process up to four streams at once. The default is one
worker. The command completes all stream comparisons in preflight before
registering streams or writing readings. It then copies and verifies
independent streams concurrently. After a lost connection, a timeout, or a
502, 503, or 504 answer, the command waits and repeats the failed step: the
server checks, one stream's preflight or copy, or the stream registration.
A repeated copy compares that stream again first, so it writes only what
the failed attempt did not publish. Waits start at one second and double up
to 30 seconds. `--retries N` sets the number of repeats per step, three by
default; `--retries 0` stops at the first error. Conflicts and changed
counts are never retried. If a copy still fails, active streams can
finish before the command exits. Rerunning the migration checks what was
published and fills any remaining gaps. Each worker opens its own HTTP
sessions, so higher worker counts increase concurrent load on both servers.

A small test copy produced this output.

```text
Found 2 raw streams and 3 legacy rows.
Skipped 1 legacy rows with no value for gateway/temperature.
Verified 2 readings in 2 destination streams.
Skipped 1 legacy rows with no value in total.
```

Each file identifies its server through `[driver]`'s `server_url` and
`server_port`, or `[server]`'s `host` and `port`. Substitute the paths
to your configurations. The initial legacy count includes rows with neither
a numeric nor a text value. The command reports those rows as skipped and
verifies that every remaining legacy reading is present in the destination.

To retry an interrupted copy, pause ingestion and rerun the command with the
same source and destination. For each stream, the command skips matching
readings, fills gaps in the legacy history, and keeps destination-only
readings, including newer live data. Different values at the same timestamp
cause a conflict before any writes. A numeric reading and a text reading at
the same timestamp also conflict.

The copy retains source IDs, stream names and property links, value kinds,
stored units, quantity kinds, timestamps, and numeric or text values. A stream
linked to several properties is copied and counted once, with all its links.
For populated legacy streams with no kind in RDF, the default read's Arrow
type tells migration whether the legacy store inferred a numeric kind.
The copy covers raw readings from registered streams. Load the plant model and other graph
data separately. Install the updated transforms to rebuild derived readings.
Keep the legacy backup for experiment runs, artifacts, logs, and older
versions of corrected readings.

## Backup and restore

These commands cover Escapement deployments. Run them in Bash on a machine
that can read the server's files, and restore with the same Acquirium version
that made the backup.

### Back up the files

Stop Acquirium and wait for it to exit. For a server running in a terminal,
press Ctrl+C in that terminal. Keep it stopped until the file copies and any
PostgreSQL dumps are complete. The graph, readings, and experiment records
refer to each other and need to come from the same stopped server.

From the directory containing `acquirium.toml`, run the following. Replace
`data_dir` below if your server uses a different path, including one set
through `ACQUIRIUM_DATA_DIR`. Choose an existing `backup_root` outside
`data_dir`.

```bash
data_dir="$PWD/.acquirium"
backup_root="$PWD"
backup_dir=$(mktemp -d "$backup_root/acquirium-backup.XXXXXX") &&
  cp -aL "$PWD/acquirium.toml" "$backup_dir/acquirium.toml" &&
  cp -aL "$data_dir/." "$backup_dir/data" &&
  printf 'Backup directory: %s\n' "$backup_dir"
```

This copies the default graph and DuckDB databases along with actor state and
driver state. Transform modules and stream catalogs live inside the Escapement engine
database, so external or PostgreSQL engine backups already include them. The
`-L` option copies the targets
of symbolic links. For any of the following paths configured outside
`data_dir`, run the matching lines with your actual paths.

```bash
cp -aL /srv/acquirium/graph "$backup_dir/graph"
cp -aL /srv/acquirium/readings.duckdb "$backup_dir/readings.duckdb"
cp -aL /srv/acquirium/experiments.duckdb "$backup_dir/experiments.duckdb"
```

Those paths correspond to `graph_path`, `engine_path`, and `experiments_path`.
Use the next step for any database setting that is a PostgreSQL URL. If all
your stores are local files, skip that step. Keep the backup directory together
and copy it to separate storage before relying on it for recovery.

### Back up PostgreSQL, if configured

Use PostgreSQL client tools compatible with your server. These commands
back up an entire database. With Acquirium still stopped, substitute the
connection URL from your configuration, including any port and TLS settings.

```bash
source_db='postgresql://acquirium@db.example.org/acquirium'
pg_dump --format=custom --file="$backup_dir/acquirium.dump" "$source_db"
```

If `engine_path` and `experiments_path` use the same database, dump it once.
If they use different databases, run the command for each and use a different
filename for each dump. [PostgreSQL backup command reference](https://www.postgresql.org/docs/current/app-pgdump.html)

### Restore into a new location

Set `backup_dir` to the directory printed during backup. Copy its data to a
new directory and create a configuration for checking the restore without
starting drivers or configured transforms. If `18000` is taken, use an available port
in the configuration and in the checks below.

```bash
backup_dir="/absolute/path/to/acquirium-backup.REPLACE_ME"
restore_dir=$(mktemp -d "$PWD/acquirium-restore.XXXXXX") &&
  cp -a "$backup_dir/data" "$restore_dir/data" &&
cat > "$restore_dir/restore.toml" <<'EOF'
[server]
host = "127.0.0.1"
port = 18000
data_dir = "data"
exact_only = true
recreate = false
EOF
```

For each external file or directory you backed up, run its matching command.

```bash
cp -a "$backup_dir/graph" "$restore_dir/graph"
cp -a "$backup_dir/readings.duckdb" "$restore_dir/readings.duckdb"
cp -a "$backup_dir/experiments.duckdb" "$restore_dir/experiments.duckdb"
```

For the files you copied, add the corresponding settings under `[server]`
in `restore.toml`.

```toml
graph_path = "graph"
engine_path = "readings.duckdb"
experiments_path = "experiments.duckdb"
```

For a PostgreSQL dump, create an empty database and restore into it. Replace
the host, user, and restore database name below. If an administrator runs
`createdb`, have them set `--owner=acquirium` using your actual server role.
Run `pg_restore` as that role so it owns the restored tables.

```bash
maintenance_db='postgresql://acquirium@db.example.org/postgres'
restored_db='postgresql://acquirium@db.example.org/acquirium_restore'
createdb --maintenance-db="$maintenance_db" acquirium_restore &&
  pg_restore --single-transaction --no-owner --no-privileges \
    --dbname="$restored_db" "$backup_dir/acquirium.dump"
```

In `restore.toml`, set `engine_path` and/or `experiments_path` to the restored
database URLs. Restore separate dumps into separate databases. If you set
`engine_schema` or a PostgreSQL `search_path` before, keep it the same for
the restored database. [PostgreSQL restore command reference](https://www.postgresql.org/docs/current/app-pgrestore.html)

Start the restore server. The `env` options below keep storage overrides
from the original server out of this check. If you run Acquirium through uv,
use `uv run acquirium server` from its project directory in the last line.

```bash
env -u ACQUIRIUM_DATA_DIR -u ACQUIRIUM_GRAPH_PATH \
    -u ACQUIRIUM_ENGINE_PATH -u ACQUIRIUM_ENGINE_SCHEMA \
    -u ACQUIRIUM_EXPERIMENTS_PATH ACQUIRIUM_RECREATE=false \
    acquirium server --config "$restore_dir/restore.toml"
```

In a second terminal, check that the server answers.

```bash
curl -fsS http://127.0.0.1:18000/health
```

It should return `{"ok":true}`. Then open a Python session and substitute a
source ID and stream name you expect in the backup.

```python
import acquirium as aq

client = aq.Acquirium(server_url="127.0.0.1", server_port=18000)
print(client.stream("gateway", "temperature").dataframe(limit=5))
```

If you recorded experiments, check a run too. Replace `REPLACE_WITH_RUN_ID`.

```bash
curl -fsS http://127.0.0.1:18000/experiments/runs/REPLACE_WITH_RUN_ID
```

After checking the restore, stop the test server. To switch to the restored
stores, stop the original server if you restarted it. Copy the saved
`acquirium.toml` beside your original config under a new name. Set its storage
paths to the restored locations, using absolute paths for local files. Set
`recreate = false` and update any storage environment overrides before
starting it.

## Schema upgrades

For a compatible experiment database, Acquirium applies pending schema changes
at startup and records them in `schema_migrations`. A failed change rolls back.
An unfamiliar migration version or name stops startup. The move to Escapement
uses the fresh-storage process above.

To add a schema change, append a consecutively numbered `Migration` in
`src/acquirium/Storage/migrations.py`. Keep existing entries unchanged. Use
the supplied transaction and test the upgrade, rollback, and reopen on DuckDB
and PostgreSQL.

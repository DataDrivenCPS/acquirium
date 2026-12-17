---
title: Storage upgrades and backups
---

(move-to-escapement)=
## Start with fresh storage

Escapement 0.5 keeps readings in a directory store. It does not open or
upgrade a store written by an earlier release, whether an earlier Escapement
release or a pre-Escapement backend. Start with fresh storage and copy the
readings across. Keep the old installation and stores for rollback, for
earlier versions of corrected readings, and for experiment runs.

For a new installation, begin at step 2 and stop after step 4.

1. Stop the old server. Back up its configuration, data directory, and any
   graph or databases stored elsewhere.
2. In the new configuration, set `data_dir` to an unused path, such as
   `.acquirium-escapement`, and leave `recreate = false`. If you set
   `graph_path`, `engine_path`, or
   `experiments_path` explicitly, give them new locations too. An experiment
   ledger in PostgreSQL should use a new database.
3. Remove the old `timeseries_backend`, `duckdb_path`, and `pg_dsn` settings
   if present. If you set them through the server's environment, remove
   `ACQUIRIUM_TIMESERIES_BACKEND`, `ACQUIRIUM_DUCKDB_PATH`, or `PG_DSN` there.
4. [Start the server with the new configuration](cli.md#acquirium-server).
   Load the plant model. Verify that you can read a sample before
   installing transforms.
5. Start the old server from its backup and copy its readings with
   [`acquirium migrate`](legacy-migration.md), which also covers rolling back.
   Then install the transforms, which rebuild the derived readings.

Use the old Acquirium version to read experiment runs and older versions of
readings from its original stores or a backup.

```{warning}
`recreate = true` erases the configured data directory and clears the
experiment database, including one configured outside that directory.
Use a new path when moving to a new release's storage.
```

## Backup and restore

These commands cover deployments of this release. Run them in Bash on a machine
that can read the server's files, and restore with the same Acquirium version
that made the backup.

### Back up the files

Stop Acquirium and wait for it to exit. For a server running in a terminal,
press Ctrl+C in that terminal. Keep it stopped until the file copies and any
PostgreSQL dump are complete. The graph, readings, and experiment records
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

This copies the default graph, the Escapement directory and the experiment
database along with driver state. Transform modules and stream catalogs live
inside the Escapement directory, so a copy of it includes them. The
`-L` option copies the targets
of symbolic links. For any of the following paths configured outside
`data_dir`, run the matching lines with your actual paths.

```bash
cp -aL /srv/acquirium/graph "$backup_dir/graph"
cp -aL /srv/acquirium/readings "$backup_dir/readings"
cp -aL /srv/acquirium/experiments.duckdb "$backup_dir/experiments.duckdb"
```

Those paths correspond to `graph_path`, `engine_path`, and `experiments_path`.
Use the next step if `experiments_path` is a PostgreSQL URL. If all your
stores are local, skip that step. Keep the backup directory together
and copy it to separate storage before relying on it for recovery.

### Back up a PostgreSQL experiment ledger, if configured

Use PostgreSQL client tools compatible with your server. These commands
back up an entire database. With Acquirium still stopped, substitute the
connection URL from your configuration, including any port and TLS settings.

```bash
source_db='postgresql://acquirium@db.example.org/acquirium'
pg_dump --format=custom --file="$backup_dir/acquirium.dump" "$source_db"
```

[PostgreSQL backup command reference](https://www.postgresql.org/docs/current/app-pgdump.html)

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
cp -a "$backup_dir/readings" "$restore_dir/readings"
cp -a "$backup_dir/experiments.duckdb" "$restore_dir/experiments.duckdb"
```

For the files you copied, add the corresponding settings under `[server]`
in `restore.toml`.

```toml
graph_path = "graph"
engine_path = "readings"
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

In `restore.toml`, set `experiments_path` to the restored database URL. If
you set a PostgreSQL `search_path` before, keep it the same for the restored
database. [PostgreSQL restore command reference](https://www.postgresql.org/docs/current/app-pgrestore.html)

Start the restore server. The `env` options below keep storage overrides
from the original server out of this check. If you run Acquirium through uv,
use `uv run acquirium server` from its project directory in the last line.

```bash
env -u ACQUIRIUM_DATA_DIR -u ACQUIRIUM_GRAPH_PATH \
    -u ACQUIRIUM_ENGINE_PATH \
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

The experiment ledger and the logbook keep their tables in SQL. At startup
Acquirium applies their pending schema changes and records them in
`schema_migrations`, keyed by component and version. A failed change rolls
back. An unfamiliar migration version or name stops startup. The ledger's
version 1 creates its whole schema; ledgers from releases before it are not
upgraded. Readings move to a new release through the fresh-storage process
above.

To add a schema change, append a consecutively numbered `Migration` in
`src/acquirium/Storage/migrations.py`. Keep existing entries unchanged. Use
the supplied transaction and test the upgrade, rollback, and reopen on DuckDB
and PostgreSQL.

---
title: Server configuration
---

## The [server] section

Start with the defaults. For a standalone server that only accepts local
connections, put this in `acquirium.toml` and [start the server](cli.md#acquirium-server).

```toml
[server]
host = "127.0.0.1"
data_dir = ".acquirium"
```

Relative paths resolve against the configuration file. Keep server settings
above the first driver, transform or actor declaration. Each `[[transforms]]`
and `[[actors]]` entry accepts only a nonempty `spec` string.

The tables below show standalone defaults. Python's `aq.init()` uses loopback,
an automatic port, persistent storage and exact matching by default.

### Resource settings

Run `acquirium status --verbose` to check the effective settings and process memory.
Use `acquirium status --watch` during the workload. Look for a fault,
paused calculation or missing input first. Compare several samples to
distinguish a temporary burst from a growing backlog.

| What you observe | First experiment | What to measure |
|---|---|---|
| Pending writes keep growing | Check storage latency and group small writes together. | Does the queue drain after a burst? Larger batches can delay individual readings. |
| Writes publish promptly but calculations fall behind during backfills | Try `build_workers = 1` if currently higher. | Check whether live results arrive sooner and how much longer the build takes. |
| Evaluation falls further behind the eligible epoch even without backfills | Inspect the slow transform. If independent scopes are ready and CPU and memory are available, try one more live worker. | Compare time to a fresh result and worker memory. Extra workers cannot parallelize a single sequence of dependent windows. |
| Only historical work is slow | If resources are available, try one more build worker. | Time the same range and check live freshness. |
| Memory rises during a backfill | Check which processes grew. If workers account for the increase, reduce build concurrency. | Watch available system memory and build time. |

Epoch differences count progress steps. Measure elapsed time separately
for a freshness target. Restart after changing one setting and repeat the
same workload. For a costly calculation, [simulate a short range](../../how-to/simulate-transforms.md)
where supported.

| Key | Default | Meaning |
|---|---|---|
| `live_workers` | `2` | workers for live calculations |
| `build_workers` | `live_workers` | Python workers for backfills, recomputation and deferred work |

Both pools share CPU and memory. Build workers start on demand and
inherit the live count. To change only live concurrency, set the build
count explicitly. For example, to reserve more capacity for live work
during a rebuild, try this in your existing server section.

```toml
[server]
live_workers = 2
build_workers = 1
```

### Storage and history

| Key | Default | Meaning |
|---|---|---|
| `data_dir` | `".acquirium"` | root directory for local graph, embedding, and default DuckDB files |
| `engine_path` | `data_dir/escapement` | Escapement directory, including the DuckDB catalog and sealed Parquet files |
| `graph_path` | `data_dir/.oxigraph` | graph store location |
| `experiments_path` | `data_dir/experiments.duckdb` | experiment ledger |

Readings never expire because of their age. If you correct a measurement
from 2020, queries return the corrected value at its original timestamp.
Escapement automatically cleans up superseded versions after 30 days,
once readers and calculations release them. Remove `retention` and
`history_epochs` from existing configurations.

Only the experiment ledger supports PostgreSQL. See [Storage upgrades and backups](storage-migrations.md)
before opening an existing directory.

### Network and startup

| Key | Default | Meaning |
|---|---|---|
| `host` | `"0.0.0.0"` | bind host |
| `port` | `8000` | bind port |
| `enabled` | `true` | `false` skips the HTTP server and pushes `[[drivers]]` to a remote server |
| `exact_only` | `false` | index concepts without embedding them; see below |
| `embedding_model` | `"BAAI/bge-small-en-v1.5-fp32"` | model for the text matcher index |
| `recreate` | `false` | wipe the data directory and start fresh; see below |

**`recreate = true` clears local data at startup.** Back up the entire
store before using it. The server runs in one process. Its transform
workers run separately.

### Advanced limits

| Key | Default | Meaning |
|---|---|---|
| `duckdb_memory_limit` | a quarter of memory | DuckDB buffer manager limit only, for example `"4GB"` |
| `max_pending_requests` | `100000` | bound on accepted requests awaiting publication |
| `drain_timeout` | `10` | seconds to wait for pending work at shutdown |

The default is a quarter of the machine's memory, or of the container's limit
when one is set. A DuckDB buffer limit leaves other allocations, including
Python workers and Polars frames, outside the limit. Work that needs more
writes temporary files under `data_dir`, so a higher limit can speed up large
imports and rebuilds on a machine that has memory to spare. Increasing the pending request limit lets
more work queue up without increasing publication throughput.

### Exact-only matching

    [server]
    exact_only = true

The two concept indexes are built as usual, but their surfaces are never
embedded. No model is downloaded or loaded, nothing is written under
`data_dir/embedding_cache`, and the first-start index build takes seconds
instead of several minutes. This is useful for a small deployment, a host
without internet access, or CI.

Close matches are not found in this mode. The text matcher still answers
exact names, labels and unit symbols (`"aeration basin"`, `"mg/L"`), and
returns the same URIs and kinds it would with embeddings on. A text that is
only close (`"basin for aeration"`) matches nothing instead of the closest
concept.
`GET /embedding_status` reports `"semantic": false`.

The flag is a start-time choice, not a property of the data directory. A later
standalone server start without it builds the embeddings normally; zero-config
`aq.init()` continues to default to exact-only matching.

### Environment variables

| variable | replaces |
|---|---|
| `ACQUIRIUM_DATA_DIR` | `[server] data_dir` |
| `ACQUIRIUM_ENGINE_PATH` | `[server] engine_path` |
| `ACQUIRIUM_EXPERIMENTS_PATH` | `[server] experiments_path` |
| `ACQUIRIUM_LIVE_WORKERS` | `[server] live_workers` |
| `ACQUIRIUM_BUILD_WORKERS` | `[server] build_workers` |
| `ACQUIRIUM_MAX_PENDING_REQUESTS` | `[server] max_pending_requests` |
| `ACQUIRIUM_DUCKDB_MEMORY_LIMIT` | `[server] duckdb_memory_limit` |
| `ACQUIRIUM_DRAIN_TIMEOUT` | `[server] drain_timeout` |
| `ACQUIRIUM_GRAPH_PATH` | `[server] graph_path` |
| `ACQUIRIUM_EMBEDDING_MODEL` | `[server] embedding_model` |
| `ACQUIRIUM_EXACT_ONLY` | `[server] exact_only` |
| `ACQUIRIUM_RECREATE` | `[server] recreate` |

Environment variables override TOML values. Check them if an edit appears
to have no effect. Remove `engine_schema` and `ACQUIRIUM_ENGINE_SCHEMA`.
Use `live_workers` in place of `engine_workers` and `duckdb_memory_limit` in
place of `memory_limit`. The server flags obsolete settings at startup.

### Updating an existing configuration

Acquirium manages read batches, storage layout, maintenance and evaluation
scheduling automatically. If startup flags an obsolete option, remove it
from the file and environment. **If you created a store with a custom
partition width**, keep the original server and configuration available.
[Copy readings](copy-readings.md) into a new store before switching over.
Do not use `recreate` to resolve a storage mismatch.

## The [driver] and [[drivers]] sections

These declare the drivers the server starts; they are documented in the
[driver reference](../drivers/configuration.md).
One key concerns the server itself: `[driver] server_url` and `server_port`
are the address driver processes use to reach the server. The server also uses
that address for the client which builds the configured `[[transforms]]` at startup and on reload.
The default (`127.0.0.1` and the `[server]` port) is right for a single-host
setup; set them when the bind address is not reachable under that name.
Note that `127.0.0.1` is preferred over `localhost`: the server listens on IPv4
only, `localhost` resolves to `::1` first, and on Windows every new connection
waits about 2 s for the IPv6 attempt to fail. The server closes idle
connections after 5 s, so a driver ticking every 10 s reconnects on each tick
and, with `localhost`, pays that delay every time.

## The [[transforms]] section

Each `[[transforms]]` entry names a module-level transform instance (or list of
instances) for the server to install, for example
`spec = "calculations.py:transforms"`. The server installs them at startup and
on `acquirium reload`. See [installing transforms](../transforms/deploying.md).

## The [[actors]] section

Each entry names an actor with `spec = "training.py:trainer"`. Keep the
configured name stable to resume its checkpoint. See [actor recovery](../actors.md#child-processes-and-recovery)
and [installation outcomes](../transforms/deploying.md#installation-outcomes).

## The [ontologies] section

The package ships five ontologies, registered under canonical IRIs at
startup:

| ontology | canonical IRI |
|---|---|
| NAWI Water | `https://watermetadata.org/ontology/watr` |
| ASHRAE 223P | `http://data.ashrae.org/standard223/1.0/model/all` |
| QUDT units | `https://qudt.org/vocab/unit` |
| QUDT quantity kinds | `https://qudt.org/vocab/quantitykind` |
| Brick ref-schema | `https://brickschema.org/schema/Brick/ref` |

`[ontologies] sources` adds to or replaces this set:

```toml
[ontologies]
sources = [
  "./local-extensions.ttl",                       # add under its declared IRI
  { source = "https://qudt.org/3.3.0/vocab/unit", # replace a bundled graph
    as     = "https://qudt.org/vocab/unit" },
]
```

A plain string loads the file or URL and registers it under whatever IRI its
`owl:Ontology` declaration uses.
The `{ source, as }` form rewrites that IRI to `as` and replaces any graph
already registered there.
Replacing a bundled ontology requires the `as` form; a plain string pointing
at an already-populated IRI is skipped.

Note that `[ontologies]` is read from the config file only, with no
environment variable.

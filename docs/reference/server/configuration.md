---
title: Server configuration
---

This is the reference for `acquirium.toml`: every key of the `[server]`
section, the environment variables that override them, the `[ontologies]`
section, and the endpoint map.
The driver sections are in the [driver reference](../drivers/configuration.md).
For starting the server, see [run the server](cli.md#acquirium-server).

Relative paths in a config file always resolve against that file's own
directory, never the working directory.

Before opening storage the server checks that each `[[transforms]]` and
`[[actors]]` table contains only a nonempty `spec` string. TOML keys following
one of those headings belong to that entry. Move resource settings into
`[server]` above the first declaration. The startup log times storage,
plan recovery, graph verification and compilation. Python imports and binding
errors still follow the declaration recovery policy. Check `acquirium doctor`
after startup to confirm the configuration installed.

## The [server] section

All servers use one embedded Escapement engine and one embedded Oxigraph graph.
Paths resolve relative to the configuration file.

```toml
[server]
host               = "0.0.0.0"
port               = 8000
data_dir           = ".acquirium"
live_workers       = 2
build_workers      = 1
duckdb_memory_limit = "4GB"
partition_interval = 4838400
```

| key | default | meaning |
|---|---|---|
| `host` | `"0.0.0.0"` | bind host |
| `port` | `8000` | bind port |
| `data_dir` | `".acquirium"` | root directory for local graph, embedding, and default DuckDB files |
| `engine_path` | `data_dir/escapement` | Escapement directory, including the DuckDB catalog and sealed Parquet files |
| `actor_state_max_bytes` | `67108864` | positive byte limit for a new encoded actor checkpoint |
| `experiments_path` | `data_dir/experiments.duckdb` | experiment ledger |
| `live_workers` | `2` | Python workers for live evaluation; see [resource settings](#resource-settings) |
| `build_workers` | `live_workers` | Python workers for backfills, recomputation and deferred work |
| `evaluation_row_budget` | engine default (`500000`) | advanced: approximate rows one evaluation pass reads |
| `epoch_requests` | `128` | maximum requests per source publication |
| `max_pending_requests` | `100000` | bound on accepted requests awaiting publication |
| `duckdb_memory_limit` | engine default | DuckDB buffer manager limit only, for example `"4GB"` |
| `partition_interval` | `4838400` | span width in seconds (56 days), fixed when creating the store |
| `stream_groups` | `8` | target contiguous stream ID groups per span, separately for sources and derived readings |
| `seal_after` | `4838400` | seconds after a span ends before sealing it to Parquet |
| `retention` | `2592000` | seconds of prior commit history to retain (30 days) |
| `change_log_rows` | `1000000` | wake maintenance at this many changes, with an idle timer for smaller batches |
| `settlement_rows` | `1000000` | target changes per transaction, with larger single epochs kept whole |
| `drain_timeout` | `10` | seconds to wait for pending work at shutdown |
| `graph_path` | `data_dir/.oxigraph` | graph store location |
| `embedding_model` | `"BAAI/bge-small-en-v1.5-fp32"` | model for the text matcher index |
| `exact_only` | `false` | index concepts without embedding them; see below |
| `recreate` | `false` | wipe the data directory and start fresh; see below |
| `read_batch_size` | `50000` | rows per Arrow batch on timeseries reads |
| `workers` | `1` | must stay 1 |
| `enabled` | `true` | `false` skips the HTTP server and pushes `[[drivers]]` to a remote server |

`aq.init()` uses loopback, an automatically selected port, persistent storage,
and exact-only resolution by default. Its first caller owns the server lifetime.

These are the standalone `acquirium server` defaults. The managed local
runtime started by `aq.init()` uses `host="127.0.0.1"`, `port=0`, one worker,
and `exact_only=true`. A supplied config can override supported settings such
as the port, storage paths and matching mode. The managed runtime
still enforces loopback, persistence, and a single worker.

`recreate = true` clears the local data directory at startup. Back up the
whole store before using it. See [Storage upgrades and backups](storage-migrations.md) before opening an existing directory. The separate experiment ledger can use PostgreSQL.

Reopen with the same span width. Use `seal_after = "none"` for native
storage or zero to allow an explicit flush to seal the current span.
Use `retention = "none"` to disable age-based pruning. Retention applies
to prior versions, so a current reading stays available even if its
timestamp is older than the history window. Replace `history_epochs` with
a duration in seconds chosen for the required history.

### Resource settings

Escapement evaluates transforms in two pools of Python worker processes.
**Live workers** (`live_workers`, two by default) bring derived values up to
each write. **Build workers** (`build_workers`) run backfills, recomputation
and work deferred to the background. Their pool starts when there is such
work, and its size inherits `live_workers` when omitted. Both pools share the
machine's cores, so on a laptop two live workers and one build worker keep
writes responsive during a long rebuild.

```toml
[server]
live_workers  = 2
build_workers = 1
```

`evaluation_row_budget` is an advanced setting, left unset in the example
configuration. It is an approximate target for the rows one evaluation pass
reads, its inputs and the stored outputs it reads to compare with, and
defaults to Escapement's 500,000. It applies to each live or build pass
independently, and up to two build passes can run at once, so it is not a
bound on the server's memory. A single large window, wide downstream fan-out,
the differences a pass holds before it commits and Python's own allocations
can all exceed what the budget suggests. A very small budget makes long
sequential repairs much slower: in Escapement's measurements, 8,760 hourly
windows of a running total took 3.5 s at the default, 75 s at 20,000 rows
and about 12 minutes at 2,000.

`duckdb_memory_limit` limits DuckDB's buffer manager, for example `"4GB"`. It
does not cover Python workers, transform calculations or other allocations,
and there is no server-wide memory cap.

#### Choosing resource settings

Start from the defaults. `acquirium doctor` shows the values in effect and
which ones were left unset.

- **Memory during backfills.** Lower `build_workers` first. Each build
  worker is a Python process that holds its own calculation's data, so fewer
  workers hold less at once. Live evaluation keeps its own pool, so writes
  stay current.
- **The row budget is a pacing target, not a memory limit.** Leave
  `evaluation_row_budget` at 500,000 unless a measurement shows a reason to
  change it. A smaller budget splits work into more passes. It does not
  cap memory, because one window or a wide fan-out can exceed it. It slows
  transforms that carry state from one window to the next, and the readers
  downstream of a recomputation wait longer for their own passes.
- **DuckDB memory.** Set `duckdb_memory_limit` when DuckDB's buffers
  compete with other processes on the machine. It bounds DuckDB only.
  Python workers, Polars frames and the server's own allocations come on
  top. Leave headroom for them.
- **When something is slow or heavy, pause and investigate.** Pause the
  transform (`client.pause(name)`) to stop its work without losing its
  place. Reproduce one scope and a short range with
  [simulation](../../how-to/simulate-transforms.md) to measure its input
  rows, time and memory. Simulation runs independent calculations only. A
  transform that carries state from one window to the next cannot be
  simulated, so try it on a copy of the data instead. Use
  `acquirium reload --dry-run` or `preview_recompute` to see how much work a
  change starts. Resume when the cause is clear. Do not change the budget to work around a
  calculation that reads more than it needs.

Remove `engine_schema` and `ACQUIRIUM_ENGINE_SCHEMA` before starting
the server. PostgreSQL is supported only for the experiment ledger.

Worker counts and the row budget must be positive integers. The settings
`engine_workers` and `memory_limit`, and their variables
`ACQUIRIUM_ENGINE_WORKERS` and `ACQUIRIUM_MEMORY_LIMIT`, were renamed; a
server that still sets one refuses to start and names the replacement.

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
| `ACQUIRIUM_EVALUATION_ROW_BUDGET` | `[server] evaluation_row_budget` |
| `ACQUIRIUM_EPOCH_REQUESTS` | `[server] epoch_requests` |
| `ACQUIRIUM_MAX_PENDING_REQUESTS` | `[server] max_pending_requests` |
| `ACQUIRIUM_DUCKDB_MEMORY_LIMIT` | `[server] duckdb_memory_limit` |
| `ACQUIRIUM_PARTITION_INTERVAL` | `[server] partition_interval` |
| `ACQUIRIUM_STREAM_GROUPS` | `[server] stream_groups` |
| `ACQUIRIUM_SEAL_AFTER` | `[server] seal_after` |
| `ACQUIRIUM_RETENTION` | `[server] retention` |
| `ACQUIRIUM_CHANGE_LOG_ROWS` | `[server] change_log_rows` |
| `ACQUIRIUM_SETTLEMENT_ROWS` | `[server] settlement_rows` |
| `ACQUIRIUM_ACTOR_STATE_MAX_BYTES` | `[server] actor_state_max_bytes` |
| `ACQUIRIUM_DRAIN_TIMEOUT` | `[server] drain_timeout` |
| `ACQUIRIUM_GRAPH_PATH` | `[server] graph_path` |
| `ACQUIRIUM_EMBEDDING_MODEL` | `[server] embedding_model` |
| `ACQUIRIUM_EXACT_ONLY` | `[server] exact_only` |
| `ACQUIRIUM_RECREATE` | `[server] recreate` |
| `ACQUIRIUM_WORKERS` | `[server] workers` |

An environment variable has higher precedence compared to the toml variables.
Check the environment when a config edit appears to have no effect.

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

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

## The [server] section

```toml
[server]
host = "127.0.0.1"
data_dir = ".acquirium"
```

| key | default | meaning |
|---|---|---|
| `host` | `"0.0.0.0"` | bind host |
| `port` | `8000` | bind port |
| `data_dir` | `".acquirium"` | root directory for local graph, embedding, and default DuckDB files |
| `engine_path` | `data_dir/escapement` | Escapement directory, including the DuckDB catalog and sealed Parquet files |
| `experiments_path` | `data_dir/experiments.duckdb` | experiment ledger |
| `live_workers` | `2` | Python workers for live evaluation; see [resource settings](#resource-settings) |
| `build_workers` | `live_workers` | Python workers for backfills, recomputation and deferred work |
| `max_pending_requests` | `100000` | bound on accepted requests awaiting publication |
| `duckdb_memory_limit` | engine default | DuckDB buffer manager limit only, for example `"4GB"` |
| `drain_timeout` | `10` | seconds to wait for pending work at shutdown |
| `graph_path` | `data_dir/.oxigraph` | graph store location |
| `embedding_model` | `"BAAI/bge-small-en-v1.5-fp32"` | model for the text matcher index |
| `exact_only` | `false` | index concepts without embedding them; see below |
| `recreate` | `false` | wipe the data directory and start fresh; see below |
| `enabled` | `true` | `false` skips the HTTP server and pushes `[[drivers]]` to a remote server |

Relative paths resolve against the config file's directory.

These are the standalone `acquirium server` defaults. The managed local
runtime started by `aq.init()` uses `host="127.0.0.1"`, `port=0`, one worker,
and `exact_only=true`. A supplied config can override supported settings such
as the port, storage paths and matching mode. The managed runtime
still enforces loopback, persistence, and a single worker.

`recreate = true` clears the local data directory at startup. Back up the
whole store before using it. Earlier store layouts are unsupported. This build
supports the DuckDB directory store and refuses PostgreSQL URLs.

Readings never expire because of their age. If you correct a measurement
from 2020, queries return the corrected value at its original timestamp.
Escapement automatically cleans up superseded versions after 30 days,
once readers and calculations release them. Remove `retention` and
`history_epochs` from existing configurations.

### Resource settings

Remove `engine_schema` and `ACQUIRIUM_ENGINE_SCHEMA` before startup. Only the experiment ledger (`experiments_path`) accepts PostgreSQL.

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

`duckdb_memory_limit` limits DuckDB's buffer manager, for example `"4GB"`. It
does not cover Python workers, transform calculations or other allocations,
and there is no server-wide memory cap.

Worker counts must be positive integers. The settings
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
| `ACQUIRIUM_MAX_PENDING_REQUESTS` | `[server] max_pending_requests` |
| `ACQUIRIUM_DUCKDB_MEMORY_LIMIT` | `[server] duckdb_memory_limit` |
| `ACQUIRIUM_DRAIN_TIMEOUT` | `[server] drain_timeout` |
| `ACQUIRIUM_GRAPH_PATH` | `[server] graph_path` |
| `ACQUIRIUM_EMBEDDING_MODEL` | `[server] embedding_model` |
| `ACQUIRIUM_EXACT_ONLY` | `[server] exact_only` |
| `ACQUIRIUM_RECREATE` | `[server] recreate` |

An environment variable has higher precedence compared to the toml variables.
Check the environment when a config edit appears to have no effect.

## The [[actors]] section

Each `[[actors]]` entry names a declaration with `spec = "file.py:instance"`.
The server registers the output streams and publishes the transform plan
before it starts the children. Set `actor_state_max_bytes` under `[server]`
to limit each encoded state file. See [Actors and timers](../actors.md).

## The [driver] and [[drivers]] sections

These declare the drivers the server starts; they are documented in the
[driver reference](../drivers/configuration.md).
One key concerns the server itself: `[driver] server_url` and `server_port`
are the address driver actors use to reach the server. The server also uses
that address for the client which deploys configured `[[apps]]` after startup.
The default (`127.0.0.1` and the `[server]` port) is right for a single-host
setup; set them when the bind address is not reachable under that name.
Note that `127.0.0.1` is preferred over `localhost`: the server listens on IPv4
only, `localhost` resolves to `::1` first, and on Windows every new connection
waits about 2 s for the IPv6 attempt to fail. The server closes idle
connections after 5 s, so an actor ticking every 10 s reconnects on each tick
and, with `localhost`, pays that delay every time.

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

## The HTTP API

The Python client covers all of these; the raw endpoints are listed for
scripting against the server directly.
This table is the map; each endpoint's parameters and response shape are in
the [HTTP API reference](http-api.md).
A running server also serves the generated OpenAPI schema at `/docs` and
`/openapi.json`.

| area | endpoints |
|---|---|
| liveness | `GET /health`, `GET /graph_version`, `GET /embedding_status` |
| graph | `POST /insert_graph`, `GET /export_graph`, `POST /sparql_update`, `POST /validate_graph`, `GET /namespace/list` |
| sparql | `GET /sparql` (standards-compatible), `POST /sparql_json` (typed `{columns, rows, datatypes}`) |
| timeseries | `POST /insert_timeseries`, `POST /insert_timeseries_arrow`, `GET /timeseries`, `POST /timeseries`, `POST /timeseries_info` |
| resolution | `GET /resolve_text`, `POST /resolve_record`, `POST /resolve_unit`, `POST /resolve_conversion`, `POST /conversion_factors` |
| drivers | `POST /drivers/start`, `POST /drivers/stop`, `GET /drivers/list` |
| apps | `GET /apps`, `GET /apps/{name}`, `PUT /apps/{name}`, `POST /apps/check`, `DELETE /apps/{name}`, `POST /apps/{name}/reprocess`, `GET /materialization/dag` |
| logbook | `POST /insert_log`, `GET /query_logs`, `DELETE /delete_logs` |

The conventions across all of them:

- Almost every failure is an HTTP 400 with the reason in `detail`.
  404 is reserved for an unknown driver or app.
- GET and POST on `/timeseries` stream Arrow record batches.
- `/sparql_json` accepts POST with a JSON body because resolved traversal
  queries exceed URL length limits; the client always POSTs.
- `GET /sparql` is the SPARQL 1.1 endpoint for outside tools, with content
  negotiation on `Accept`. `/sparql_json` stays for the Python client's
  `{columns, rows, datatypes}` contract.
- Graph reads take `include_dependencies` (default true) and `wait_for_fresh`
  (default false).

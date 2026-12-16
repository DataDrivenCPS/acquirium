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

All servers use one embedded Escapement engine and one embedded Oxigraph graph.
Paths resolve relative to the configuration file.

```toml
[server]
host               = "0.0.0.0"
port               = 8000
data_dir           = ".acquirium"
memory_limit       = "4GB"
partition_interval = 4838400
```

| key | default | meaning |
|---|---|---|
| `host` | `"0.0.0.0"` | bind host |
| `port` | `8000` | bind port |
| `data_dir` | `".acquirium"` | root directory for local graph, embedding, and default DuckDB files |
| `engine_path` | `data_dir/escapement` | Escapement directory, including the DuckDB catalog and sealed Parquet files |
| `experiments_path` | `data_dir/experiments.duckdb` | experiment ledger |
| `engine_workers` | `2` | Python evaluation workers |
| `epoch_requests` | `128` | maximum requests per source publication |
| `max_pending_requests` | `100000` | bound on accepted requests awaiting publication |
| `memory_limit` | engine default | DuckDB buffer manager limit, for example `"4GB"` |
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
whole store before using it. Legacy readings require a
[migration to a fresh directory](layout10-rehearsal.md). This build
requires a DuckDB directory for readings. The separate experiment ledger can use PostgreSQL.

Reopen with the same span width. Use `seal_after = "none"` for native
storage or zero to allow an explicit flush to seal the current span.
Use `retention = "none"` to disable age-based pruning. Retention applies
to prior versions, so a current reading stays available even if its
timestamp is older than the history window. Replace `history_epochs` with
a duration in seconds chosen for the required history.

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
| `ACQUIRIUM_ENGINE_WORKERS` | `[server] engine_workers` |
| `ACQUIRIUM_EPOCH_REQUESTS` | `[server] epoch_requests` |
| `ACQUIRIUM_MAX_PENDING_REQUESTS` | `[server] max_pending_requests` |
| `ACQUIRIUM_MEMORY_LIMIT` | `[server] memory_limit` |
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
on `acquirium reload`, all or nothing. See [installing transforms](../transforms/deploying.md).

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
| graph | `POST /insert_graph`, `GET /export_graph`, `POST /sparql_update`, `POST /streams/register`, `POST /validate_graph`, `GET /namespace/list` |
| sparql | `GET /sparql` (standards-compatible), `GET\|POST /sparql_json` (legacy `{columns, rows}`) |
| timeseries | `POST /insert_timeseries`, `POST /insert_timeseries_arrow`, `GET /timeseries`, `POST /timeseries_info` |
| resolution | `GET /resolve_text`, `POST /resolve_record`, `POST /resolve_unit`, `POST /resolve_conversion`, `POST /conversion_factors` |
| drivers | `POST /drivers/start`, `POST /drivers/stop`, `GET /drivers/list` |
| transforms | `GET /transforms`, `GET /transforms/{name}`, `POST /transforms/preview`, `POST /reload` |
| logbook | `POST /insert_log`, `GET /query_logs`, `DELETE /delete_logs` |

The conventions across all of them:

- Almost every failure is an HTTP 400 with the reason in `detail`.
  404 is reserved for an unknown driver or transform.
- `GET /timeseries` streams Arrow record batches, not JSON.
- `/sparql_json` accepts POST with a JSON body because resolved traversal
  queries exceed URL length limits; the client always POSTs.
- `GET /sparql` is the SPARQL 1.1 endpoint for outside tools, with content
  negotiation on `Accept`. `/sparql_json` stays for the Python client's
  `{columns, rows}` contract.
- Graph reads take `include_dependencies` (default true) and `wait_for_fresh`
  (default false).

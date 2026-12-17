---
title: Server configuration
---

This is the reference for `acquirium.toml`: every key of the `[server]`
section, the environment variables that override them, the `[ontologies]`
section, and the `[[transforms]]` section.
The driver sections are in the [driver reference](../drivers/configuration.md).
For starting the server, see [run the server](cli.md#acquirium-server).

Relative paths in a config file always resolve against that file's own
directory, never the working directory.

All servers use one embedded Escapement engine and one embedded Oxigraph graph.

```toml
[server]
host = "127.0.0.1"
port = 8000
data_dir = ".acquirium"
exact_only = true
recreate = false
engine_workers = 2
epoch_requests = 128
max_pending_requests = 100000
memory_limit = "4GB"
```

| Setting | Default | Meaning |
| --- | --- | --- |
| `data_dir` | `.acquirium` | Graph, indexes, cached calculation artifacts, and the default Escapement directory |
| `engine_path` | `data_dir/escapement` | Escapement directory: its DuckDB catalog and sealed Parquet files. A PostgreSQL URL is refused |
| `experiments_path` | `data_dir/experiments.duckdb` | Experiment ledger: a DuckDB file or a `postgres://` URL. Holds Studies, runs, observations, artifact bytes, and logbook entries; their samples are Escapement streams |
| `engine_workers` | 2 | Python workers available to synchronous transform calculations |
| `epoch_requests` | 128 | Maximum accepted requests published per source epoch |
| `max_pending_requests` | 100000 | Maximum accepted requests awaiting publication. A full queue returns HTTP 503 for new requests |
| `memory_limit` | engine default | DuckDB buffer manager limit, for example `"4GB"` |
| `partition_interval` | 4838400 | Span width in seconds (56 days). Fixed when the store is created; reopen with the same width |
| `stream_groups` | 8 | Target contiguous stream ID groups per span, separately for sources and derived readings |
| `seal_after` | 4838400 | Seconds after a span ends before it is sealed to Parquet. `"none"` keeps every span native; zero lets an explicit flush seal the current span |
| `retention` | 2592000 | Seconds of prior versions to keep (30 days). `"none"` disables age-based pruning. A current reading stays readable whatever its timestamp |
| `change_log_rows` | 1000000 | Changes that wake storage maintenance; an idle timer handles smaller batches |
| `settlement_rows` | 1000000 | Target changes per maintenance transaction. A larger single epoch is kept whole |
| `drain_timeout` | 10 | Seconds shutdown waits for pending writes to publish; what's left is processed at the next start |
| `graph_path` | `data_dir/.oxigraph` | Embedded RDF storage |
| `embedding_model` | `BAAI/bge-small-en-v1.5-fp32` | Model that embeds ontology concepts for close text matches |
| `exact_only` | false | Match text exactly, without an embedding model; see [exact-only matching](#exact-only-matching) |
| `recreate` | false | Explicitly erase the configured data directory and the experiment ledger at startup |
| `read_batch_size` | 50000 | Arrow response page size |
| `workers` | 1 | HTTP processes; must remain one |
| `host`, `port` | `0.0.0.0`, 8000 | Standalone bind address |
| `enabled` | true | With `false`, `acquirium server` starts no server and sends the config's `[[drivers]]` to the server named in `[driver]` |

`aq.init()` uses loopback, an automatically selected port, persistent storage,
and exact-only resolution by default. Its first caller owns the server lifetime.

Readings written by an earlier release need [fresh storage](storage-migrations.md#move-to-escapement):
this release does not open or upgrade them.

Environment overrides include `ACQUIRIUM_DATA_DIR`, `ACQUIRIUM_ENGINE_PATH`,
`ACQUIRIUM_EXPERIMENTS_PATH`, `ACQUIRIUM_ENGINE_WORKERS`,
`ACQUIRIUM_EPOCH_REQUESTS`, `ACQUIRIUM_MAX_PENDING_REQUESTS`,
`ACQUIRIUM_MEMORY_LIMIT`, `ACQUIRIUM_PARTITION_INTERVAL`,
`ACQUIRIUM_STREAM_GROUPS`, `ACQUIRIUM_SEAL_AFTER`, `ACQUIRIUM_RETENTION`,
`ACQUIRIUM_CHANGE_LOG_ROWS`, `ACQUIRIUM_SETTLEMENT_ROWS`,
`ACQUIRIUM_DRAIN_TIMEOUT`, `ACQUIRIUM_GRAPH_PATH`, `ACQUIRIUM_EXACT_ONLY`,
`ACQUIRIUM_EMBEDDING_MODEL`, `ACQUIRIUM_RECREATE`, and `ACQUIRIUM_WORKERS`.
An environment variable takes precedence over the file.

## Exact-only matching

With `exact_only = true`, the server indexes ontology concepts without
embedding them. It downloads and loads no model, writes nothing under
`data_dir/embedding_cache`, and builds its indexes in seconds instead of
several minutes on first start. That suits a small deployment, a host without
internet access, or CI.

It gives up close matches. Text resolution still answers exact names, labels
and unit symbols (`"aeration basin"`, `"mg/L"`) with the same URIs it would
return with embeddings. Text that is only close (`"basin for aeration"`)
matches nothing instead of the nearest concept. `GET /embedding_status`
reports `"semantic": false`.

The setting applies to each start, not to the data directory: a later start
without it builds the embeddings.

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

Each endpoint's parameters, response and error codes are in the
[HTTP API reference](http-api.md). A running server also serves its generated
OpenAPI schema at `/docs` and `/openapi.json`.

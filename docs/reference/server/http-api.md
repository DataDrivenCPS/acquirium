---
title: HTTP API
---

This is a reference for the HTTP endpoints the acquirium server exposes
(default `http://127.0.0.1:8000`).
The Python client covers all of these; use the raw endpoints when scripting
against the server directly.

Timestamps are ISO 8601 strings (e.g. `2026-01-01T00:00:00Z`). Errors return
a JSON body `{"detail": "<message>"}`. A bad request returns 400. Unknown
drivers, transforms, and experiment runs return 404. On the readings, engine and
experiment endpoints, a server that is busy or cannot reach its database
returns 503 with `Retry-After`, which the Python client retries, and a server
fault returns 500.

The server does not check who sends a request. To require an access token,
place a reverse proxy in front of it. The Python client sends its `token` as
the header `Authorization: Bearer <token>`.

---

## System

### `GET /health`

Returns `{"ok": true}` when the server is running.

Configured drivers and transforms may still be starting when this endpoint answers.
[`GET /drivers/list`](#get-driverslist) lists drivers, and
[`GET /transforms`](#transforms) reports transform status.

### `GET /graph_version`

Returns the store-owned source-data generation and the state of the derived
query cache.
The cache is fresh when `published_version` equals `source_version` and
`is_current` is true.

```json
{
  "source_version": 42,
  "published_version": 41,
  "is_current": false,
  "rebuild_in_progress": true
}
```

Long-running clients can poll `source_version` to invalidate local query
state.
Note that this endpoint is informational; a query that must see the current
inferred data should pass `wait_for_fresh=true` itself.

### `GET /embedding_status`

Returns the current state of the semantic embedding indexes.

```json
{
  "semantic": true,
  "graph": {"state": "ready", "concepts": 120, "surfaces": 340, "error": null, "last_built": "...", "duration_s": 1.2},
  "qudt":  {"state": "ready", "concepts": 80,  "surfaces": 210, "error": null, "last_built": "...", "duration_s": 0.8}
}
```

`state` is one of `"idle"`, `"building"`, `"ready"`, or `"error"`.

`semantic` is `false` when the server runs with
[`exact_only`](configuration.md): both indexes still
build and report `"ready"`, but they answer exact matches only.

---

## Knowledge graph

### `POST /insert_graph`

Insert or replace an RDF graph.

**Request body**

```json
{
  "rdf_graph": "<file path or RDF text>",
  "format": "turtle",
  "replace": true,
  "source_id": "plant"
}
```

`format` accepts `turtle`, `n3`, `xml`, `trig`, `nquads`. `source_id` is required: use the reserved `plant` source for the shared plant model, otherwise use the owning driver or transform source ID. `replace: true` replaces only that owner's graph.

**Response** `{"ok": true, "embedding_ready": true}`

The RDF write commits before the server reconciles installed transforms. If transform
reconciliation fails, this endpoint and `/sparql_update` return success for the
graph write and include `transform_reconciliation_error`. The server retains the
published plan and reports the error in transform status while the graph is repaired.

### `GET /export_graph`

Export the RDF graph as serialized RDF.

| Parameter | Default | Description |
| --- | --- | --- |
| `include_dependencies` | `true` | Include all registered deployment/source graphs plus imported ontology/shape dependencies. `false` returns all deployment/source graphs without those dependencies. |
| `format` | `turtle` | Serialization format (`turtle`, `n3`, `xml`, `trig`, `nquads`) |

Returns the RDF document with the appropriate content type (e.g. `text/turtle`).

### `POST /validate_graph`

Validate all registered deployment data against the ontology shapes and SHACL rules. Takes no parameters.

**Response**

```json
{
  "conforms": false,
  "report": "@prefix sh: <http://www.w3.org/ns/shacl#> . ...",
  "results_text": "Validation Report\nConforms: False\nResults (364): ..."
}
```

`report` is the SHACL validation report as Turtle; `results_text` is the same report rendered for reading. Validation runs against the source data and the shapes directly, so it does not wait for a derived-graph rebuild.

### `GET /namespace/list`

Returns the server's prefix bindings as a `{prefix: uri}` map: acquirium's own
prefixes (`acq`, `point`, `qudt`, `unit`, `quantitykind`, `s223`, `g36`, `watr`,
`brick`, `ref`), the prefixes inserted models declared for their own
vocabularies, and rdflib's defaults. Generated names (`ns1`, `ns2`, ...) are
never bound, so a URI compacts to the same CURIE in every client and after a
restart.

---

## SPARQL

### `GET /sparql`

Read-only [SPARQL 1.1 Protocol](https://www.w3.org/TR/sparql11-protocol/) endpoint. It accepts `SELECT`, `ASK`, `CONSTRUCT`, and `DESCRIBE` queries through the required `query` URL parameter. SPARQL Update and POST protocol forms are not implemented yet.

| Parameter | Default | Description |
| --- | --- | --- |
| `query` | required | SPARQL query string |
| `include_dependencies` | `true` | Query inferred deployment data plus resolved ontology/shape triples. `false` queries inferred deployment data without those triples. |
| `wait_for_fresh` | `false` | Wait for inference after graph writes. `false` uses the last complete published derived graph. |

Use HTTP `Accept` to select a response serialization. The default is `application/sparql-results+json` for `SELECT`/`ASK` and `text/turtle` for `CONSTRUCT`/`DESCRIBE`.

| Query form | Supported response media types |
| --- | --- |
| `SELECT`, `ASK` | `application/sparql-results+json`, `application/sparql-results+xml`, `text/csv`, `text/tab-separated-values` |
| `CONSTRUCT`, `DESCRIBE` | `text/turtle`, `application/n-triples`, `application/rdf+xml`, `application/ld+json` |

**SELECT response (`application/sparql-results+json`)**

```json
{
  "head": {"vars": ["s", "p", "o"]},
  "results": {
    "bindings": [
      {
        "s": {"type": "uri", "value": "urn:example#foo"},
        "p": {"type": "uri", "value": "http://www.w3.org/2000/01/rdf-schema#label"},
        "o": {"type": "literal", "value": "Feed pump"}
      }
    ]
  }
}
```

Term types: `uri`, `literal`, `bnode`. Literals may include `"xml:lang"` or `"datatype"` fields.

**ASK response**

```json
{"head": {}, "boolean": true}
```

### `GET /sparql_json`

Legacy endpoint. Executes a SPARQL SELECT query and returns results in an internal `{columns, rows, datatypes}` format. Prefer `/sparql` for new code.

`rows` holds every cell as text. `datatypes` is a matrix of the same shape naming what each cell is: `"iri"` for a node, the XSD datatype IRI of a typed literal (`http://www.w3.org/2001/XMLSchema#integer`, `...#date`, ...), `null` for a plain string or an unbound cell. The Python client's `metadata()` parses typed values from it.

| Parameter | Default | Description |
| --- | --- | --- |
| `query` | required | SPARQL query string |
| `include_dependencies` | `true` | Include ontology/shape triples in the query graph |
| `wait_for_fresh` | `false` | If true, wait for pending inference after graph writes. Otherwise return the last complete published graph while rebuilding. |

Also accepts POST with the same fields as a JSON body. The Python client always POSTs, because a resolved traversal query exceeds URL length limits.

### `POST /sparql_update`

Execute a SPARQL UPDATE against one owned data graph. `/sparql` is read-only; this is the write path.

**Request body**

```json
{
  "update": "INSERT DATA { <urn:swro/P1> <http://www.w3.org/2000/01/rdf-schema#label> \"Feed pump 1\" }",
  "source_id": "plant"
}
```

| Field | Required | Description |
| --- | --- | --- |
| `update` | yes | SPARQL UPDATE (`INSERT`/`DELETE`) statement |
| `source_id` | yes | Owner of the data graph to update; use the reserved `plant` for the shared plant model |

The update is scoped to that owner's graph, so it cannot touch the plant model or another source's triples unless `source_id` names it. Drivers and transforms use their own `sparql_update()` helper, which supplies the owner for them. The client's `insert_metadata()` is one such update, sent with the reserved `metadata` source; there is no separate endpoint for it.

The server compares the graph's `owl:imports` and `owl:Ontology` triples before and after the update and recomputes the ontology closure only when they changed. After the update it removes, from the `metadata` source graph, every triple whose subject or URI object no longer appears in any other graph.

**Response** `{"ok": true, ...}`

### `POST /streams/register`

Register streams, as the client's `register_streams()` does; it is the only way a stream reference enters the graph. The body is a JSON list of registrations with the fields `register_streams()` takes. Values are plain JSON. A value that needs an RDF type is a JSON-LD value object: `{"@id": iri}` for a URI, `{"@value": text, "@type": datatype}` for a typed literal or a date, and `{"@value": text}` or `{"@value": text, "@language": tag}` for text that must stay a literal. The keys of `properties` are predicate IRIs.

```json
[
  {
    "source_id": "lab",
    "stream_name": "t1",
    "unit": "http://qudt.org/vocab/unit/DEG_C",
    "properties": {"urn:ex:gain": {"@value": "1.5", "@type": "http://www.w3.org/2001/XMLSchema#decimal"}},
    "metadata": {"installed": {"@value": "2026-01-02", "@type": "http://www.w3.org/2001/XMLSchema#date"}}
  }
]
```

The server reads the graph and checks the whole call before it writes anything, so a conflict, such as a unit that cannot be converted to the property's, returns 400 and writes nothing. It then writes the stream triples and their metadata, makes the new streams visible to inserts, and recompiles installed transforms once.

**Response** `{"ok": true, "warnings": [...]}`. `warnings` lists what was not applied, such as text that matched no unit or a value a property kept. A transform reconciliation failure adds `transform_reconciliation_error`, as for `/insert_graph`.

---

## Readings and epoch engine

| Endpoint | Contract |
| --- | --- |
| `POST /resolve_storage_keys` | Resolve property and stream URIs at an optional epoch. Ambiguous properties fail |
| `POST /stream_views` | `{uris: [...], epoch: optional}` returns the epoch and each reference's `canonical` and `raw` streams, with the canonical stage's `unit` when known |
| `POST /sparql_snapshot` | Resolve SPARQL bindings and stream views at one published epoch |
| `POST /insert_timeseries` | JSON list of `{source_id, stream_name, request_id, values, replace: false}`; items sharing a `request_id` form one atomic request, and `replace` makes that stream hold exactly `values` |
| `POST /insert_timeseries_arrow` | Arrow `source_id, stream_name, ts, value`; required `X-Acquirium-Request-Id` |
| `POST /delete_timeseries` | `{source_id, stream_name, timestamps: [UTC-ns], request_id}` |
| `GET /timeseries` | Arrow columns `ts`, `value`, and `uri`. `after=<sequence>` waits for the receipt to publish |
| `POST /timeseries` | Several streams at one epoch. Takes the `GET /timeseries` parameters as JSON, with `uris: [...]` in place of `uri`, and returns Arrow columns `ts`, `uri`, `number` and `text`. `uri` is the URI that asked for the row; `limit` and `order` apply to each URI |
| `POST /timeseries_info` | `{uris: [...], view: "canonical", epoch: optional}` to counts and UTC bounds |
| `POST /timeseries_exists` | Same read selectors; returns `{uris: [...]}` with rows present |
| `GET /engine/status` | Accepted/applied frontiers, backlog, per-operator failures, processor error, timings, worker queue/RSS, server PID and peak RSS |
| `GET /engine/snapshot` | Published epoch, applied sequence, complete active plan, per-operator failures. Returns once the plan reflects the metadata graph as of the request; while a transform install is under way it waits up to 30 s, and `plan_current` is `false` if the plan is still behind |
| `GET /engine/changes` | Bounded signed change-feed pages with `(after, skip)` cursor and complete-epoch frontier |
| `POST /engine/retry` | Request another attempt for failed operators |

Timeseries reads accept `view="canonical"` (the last canonical stage) or `"raw"`
(the chain's original input). The internal `"stored"` view reads the
requested physical stream as is.
`GET /timeseries` uses query parameters. `POST /timeseries`, `/resolve_storage_keys`,
`/timeseries_info`, and `/timeseries_exists` accept `view` and `epoch` in their
JSON bodies. Resolution, counts, and readings use the selected epoch. Without
an explicit epoch, `/timeseries` captures the current one after waiting for
`after`, if supplied. An explicit epoch must include that receipt. See
[canonical measurements](../transforms/outputs.md#canonical-measurements) and
[historical stream metadata](../../explanation/escapement-core.md#historical-stream-metadata).

`POST /sparql_snapshot` accepts `query`, `include_dependencies` (default
`true`), and `stream_columns`, the SPARQL result columns containing stream
URIs. It returns `query` with `columns` and `rows`, and `views` with `epoch`,
`streams`, and `raw_units`. HTTP 409 means the published plan has yet to catch
up to the graph. The Python client uses this endpoint for ordinary queries
that create a `DataObject`.

JSON values contain timestamp/value pairs. Integer timestamps are UTC nanoseconds;
strings must be an ISO 8601 date such as `2026-01-01`, optionally followed by `T` or a space and a time to minutes, seconds, or up to nine fractional digits, and optionally an offset such as `Z`, `+02:00` or `-0530`. A timestamp without an offset is interpreted as UTC. A request with any other string is rejected with HTTP 400 and nothing is written. Values are numbers or text,
each stored as its stream's `value_kind` ([values](../../explanation/values.md));
null, blank and non-finite values are dropped. Arrow timestamps must be timezone-aware. Duplicate keys keep the last
row before submission to the engine; source/request IDs and normalized payloads identify
retries within the bounded retry window.

JSON rows sharing a source/request ID commit as one request. Different sources
or IDs commit independently. Ingestion's `wait` query parameter is a nonnegative
publication timeout in seconds (default 30, zero for immediate durable admission).
Responses include database-scoped receipt sequences and `accepted`/`published`
state. `rows_inserted` counts normalized observations after missing values
are dropped and duplicate keys are collapsed. Failed or timed-out computation
after admission remains accepted/pending;
inspect the receipt and engine status before retrying with the same identity.
Admission capacity rejection returns HTTP 503 with `Retry-After: 1`.

The change-feed endpoint accepts `after=0`, `skip=0`, and `limit=1000`
(maximum 10,000), and returns:

| Field | Meaning |
| --- | --- |
| `changes` | signed rows, in epoch and ordinal order |
| `cursor` | `{"after", "skip"}` resume position: `{"after": complete_through, "skip": 0}` after a complete epoch, or `{"after": epoch - 1, "skip": ordinal + 1}` inside a partial epoch |
| `published_epoch` | the publication frontier when the page was cut |
| `complete_through` | every change up to this epoch has now been returned |
| `has_more` | more rows remain at or below `published_epoch` |

Pages can split epochs and correction pairs; see
[consume streaming changes](../../how-to/consume-streaming-changes.md) before
checkpointing or publishing a consumer view.

When retention expires a cursor, rebuild from a current snapshot. To follow
changes strictly after the rebuilt epoch, pass `after=<epoch>` and `skip=0`.

`GET /engine/status` reports the published epoch, admitted and applied
request sequences, current backlog, retention point, and any engine fault.
`process.peak_rss_bytes` reports the server process's peak resident memory
where available. `GET /engine/snapshot` reports the plan and stream failures
at the captured epoch.

Timeseries parameters include `uri`, optional `start` and `end` datetime strings or
`start_ns` and `end_ns` integers, optional `limit`, `order=asc|desc`, and an optional
published `epoch`. Bounds are half-open. Without a limit, paging returns the
complete range. Related reads should use the same captured epoch. `value_mode`
can be `default` for the stream's effective kind at that epoch, `numeric` for
numeric readings, `text` for text readings, or `coalesce` for every reading as
a string. Arrow timestamps are UTC nanoseconds. The `value` column is
`float64` for numeric reads and `string` otherwise.


## Semantic resolution

### `GET /resolve_text`

Resolve a free-text string to matching semantic concepts using the embedding index.

| Parameter | Default | Description |
| --- | --- | --- |
| `text` | required | Text to resolve |
| `kind` | — | Filter by concept kind (e.g. `"quantity"`, `"unit"`) |
| `top_k` | `5` | Maximum number of matches to return |
| `min_score` | `0.5` | Minimum similarity score (0–1) |
| `context` | — | Repeated query param; additional context URIs to bias matching |

**Response** `{"matches": [{"uri": "...", "score": 0.92, ...}, ...]}`

### `POST /resolve_record`

Resolve multiple fields of a structured record to semantic concepts in a single call.

**Request body**

```json
{
  "fields": [
    {"name": "temperature", "text": "supply air temp", "kind": "quantity"},
    {"name": "unit",        "text": "degF",             "kind": "unit"}
  ],
  "top_k": 5,
  "min_score": 0.5,
  "context": ["urn:example#AHU-1"]
}
```

**Response** `{"matches": {"temperature": [...], "unit": [...]}}`

---

## Unit conversion

Every unit is expressed as a multiplier and an offset against the base unit of its dimension, and a value moves between two units through that base:

```text
converted = (value + from_offset) * from_multiplier / to_multiplier - to_offset
```

### `POST /resolve_unit`

Look up a unit by URI, label, symbol, or UCUM code.

**Request body** `{"identifier": "psi"}`

**Response**

```json
{
  "uri": "http://qudt.org/vocab/unit/PSI",
  "label": "Psi",
  "symbol": "psi",
  "quantity_kind": "http://qudt.org/vocab/quantitykind/VapourPressure",
  "multiplier": 6894.757293168362,
  "offset": 0.0
}
```

### `POST /resolve_conversion`

Resolve both sides of a conversion together and return a *convertible* pair. Candidates for each side are considered jointly, so a near-match that does not convert never shadows one that does. Use this when either side is free text; use `/conversion_factors` when both URIs are already known.

**Request body**

```json
{"from_unit": "psi", "to_unit": "bar", "top_k": 5, "min_score": 0.5}
```

| Field | Required | Description |
| --- | --- | --- |
| `from_unit`, `to_unit` | yes | Unit URI or free text |
| `top_k` | no (default `5`) | Candidates considered per side |
| `min_score` | no (default `0.5`) | Minimum resolver score |

**Response** the resolved unit record for each side plus the factors between them:

```json
{
  "from": {
    "uri": "http://qudt.org/vocab/unit/PSI", "label": "Psi", "symbol": "psi",
    "multiplier": 6894.757293168362, "offset": 0.0
  },
  "to": {
    "uri": "http://qudt.org/vocab/unit/BAR", "label": "Bar", "symbol": "bar",
    "multiplier": 100000.0, "offset": 0.0
  },
  "factors": {
    "from_uri": "http://qudt.org/vocab/unit/PSI", "to_uri": "http://qudt.org/vocab/unit/BAR",
    "from_multiplier": 6894.757293168362, "from_offset": 0.0,
    "to_multiplier": 100000.0, "to_offset": 0.0, "compatible": true
  }
}
```

A request with no convertible pair among the candidates fails with HTTP 400 and both candidate lists in `detail`.

### `POST /conversion_factors`

Get the conversion factors between two units that are already identified by URI.

**Request body** `{"from_unit": "http://qudt.org/vocab/unit/PSI", "to_unit": "http://qudt.org/vocab/unit/BAR"}`

**Response**

```json
{
  "from_uri": "http://qudt.org/vocab/unit/PSI",
  "to_uri": "http://qudt.org/vocab/unit/BAR",
  "from_multiplier": 6894.757293168362,
  "from_offset": 0.0,
  "to_multiplier": 100000.0,
  "to_offset": 0.0,
  "compatible": true
}
```

`compatible` is the verdict of the dimension-vector check described in the [units guide](../../explanation/units.md#what-convertible-means).

---

## Logs

### `POST /insert_log`

Insert a log entry associated with a property URI and optional observation period. All parameters are query parameters.

| Parameter | Required | Description |
| --- | --- | --- |
| `log_timestamp` | yes | ISO 8601 timestamp for the log entry |
| `message` | yes | Log message text |
| `property_uri` | no | Semantic property URI (defaults to plant URI) |
| `observation_start` | no | ISO 8601 start of the observed period |
| `observation_end` | no | ISO 8601 end of the observed period |

**Response** `{"ok": true}`

### `GET /query_logs`

Query log entries by property URI and time range. All parameters are query parameters.

| Parameter | Description |
| --- | --- |
| `property_uri` | Filter by property URI (defaults to plant URI) |
| `log_time_start` | Earliest log timestamp (inclusive) |
| `log_time_end` | Latest log timestamp (inclusive) |
| `observation_start` | Filter by observation period start |
| `observation_end` | Filter by observation period end |

**Response** Array of log entry objects.

### `DELETE /delete_logs`

Delete all log entries for a property URI.

| Parameter | Description |
| --- | --- |
| `property_uri` | Property URI to delete logs for (defaults to plant URI) |

**Response** `{"ok": true}`

---

## Drivers

The `acquirium driver` CLI group is a thin wrapper over these three. See the [driver reference](../drivers/_index.md) for what a driver is and how it is configured.

### `POST /drivers/start`

Start a driver as a child process of this server.
Returns HTTP 503 during shutdown or when the server runs with `--reload`.

**Request body**

```json
{
  "spec": "acquirium.Drivers.BuiltInDrivers.csv_ingest:CSVIngestDriver",
  "config": {"driver": {"source_id": "ro-skid", "watch_dir": "./data", "glob": "*.csv", "format": "wide"}},
  "name": "ro-skid",
  "interval": 60.0
}
```

| Field | Required | Description |
| --- | --- | --- |
| `spec` | yes | `module.path:ClassName`, or `path/to/file.py:ClassName` resolved against the config's directory **on the server host** |
| `config` | no (default `{}`) | The full merged acquirium config; the driver reads its own entry as `self.config["driver"]` |
| `name` | no | Registry name; defaults to the spec's class name. Starting a second driver under a name already in use fails |
| `interval` | no | Tick interval in seconds; falls back to `[driver] interval`, then `10.0` |

The driver's `setup()` runs before this returns, so a slow setup means a slow response, and a setup that raises fails the request rather than leaving a registered driver behind.

**Response** `{"ok": true, "driver": {"name": ..., "spec": ..., "interval": ..., "started_at": ..., "pid": ..., "status": "running"}}`

### `POST /drivers/stop`

Signal a driver to stop. It has up to 10 seconds to finish its tick, run `stop()`, and flush buffered rows.

**Request body** `{"name": "ro-skid"}`

**Response** `{"ok": true, "name": "ro-skid", "stopped": true}`

`stopped: false` with an `error` means the driver did not exit within the window and the server killed the child process. An unknown name returns 404.

### `GET /drivers/list`

List the drivers running on this server. Takes no parameters.

**Response**

```json
{
  "ok": true,
  "drivers": [
    {
      "name": "WaterTAPParquetDriver",
      "spec": "../../scripts/parquet_driver.py:WaterTAPParquetDriver",
      "interval": 120.0,
      "started_at": "2026-08-26T22:22:39.362884+00:00",
      "pid": 12345,
      "status": "running"
    }
  ]
}
```

`status` is `running`, `stopped`, or `failed: exit code <code>`.

---

## Experiments

The experiment endpoints create Studies, declare variables, start runs, and
record values or stream references. The HTTP API calls a Study a `template`.
See the [experiment endpoint table](../experiments/_index.md) for the full list
and the [recording guide](../../how-to/record-experiments.md) for Python examples.

`GET /experiments/templates/{template_id}/runs` and
`GET /experiments/templates/{template_id}/observations` accept `status`,
`started_after`, `started_before`, and a legacy `metadata` filter encoded as a
JSON object string. Observation reads also accept `run_id` and `variable_id`.

The shared query builder selects graph nodes first. The Python client passes
the selected run IDs to these endpoints:

- `POST /experiments/templates/{template_id}/runs/query`
- `POST /experiments/templates/{template_id}/observations/query`

Example request body:

```json
{
  "run_ids": ["saved-run-id"],
  "status": "succeeded"
}
```

Both accept the same lifecycle and legacy metadata filters as their GET forms.
Observation selection bodies can also include `run_id` and `variable_id`.
Responses are the corresponding lists of run or observation objects. An empty
ID list returns an empty list. IDs are scoped to the specified Study.

Time-series observations contain stream references and recorded intervals.
Fetch the sample values through `/timeseries`; they are not embedded in the
observation response.

`POST /experiments/runs/{run_id}/record` accepts a JSON array of discriminated
entries for values, artifact bytes or digests, sample rows, and existing stream
intervals. It returns ordered observation receipts and owned sample stream URIs.
Acquirium validates the batch before admitting samples. The ledger commits
observations, artifact ownership, and graph update intent together. Sample
receipts may precede publication.

Send `X-Acquirium-Recording-Id` to retry the recording under the same
idempotency key. The samples in the batch share one engine receipt and publish
together. See [recording values](../experiments/recording.md).

`POST /experiments/metadata/sync` takes `{}` and returns
`{"ok": true, "unpublished": []}` after delivering the durable outbox and
completing scheduled declaration upgrades. `unpublished` is an always-empty
compatibility field. Delivery and document-read failures propagate; the server
does not rebuild acknowledged metadata from SQL. Restore missing authoritative
graphs with their matching backup. The Python interface synchronizes
automatically. See [storage upgrades and backups](storage-migrations.md).

## Transforms

- `GET /transforms` lists the installed transforms, their status and their instances.
- `GET /transforms/{name}` inspects one installed transform: its declaration and each instance's bindings and outputs.
- `POST /transforms/preview` reports what installing `{"transforms": [...]}`, a list of compiled declarations, beside the installed transforms would do. It installs nothing, and answers 400 with the error when a declaration fails. `client.preview` compiles `aq.Transform` and `aq.CanonicalTransform` instances into this form.
- `POST /reload` reads the server's configuration file again and installs exactly its `[[transforms]]`, all or nothing. With `{"dry_run": true}` it reports the changes instead.
- `GET /startup` reports `{"installed": bool, "error": str | null}`. `installed` turns true once the startup install has finished, whether or not it succeeded. `error` is then null, or says why the configured transforms were not installed; in that case the transforms recovered from the last run keep running. `aq.init` waits for it and reports the error without raising.

See the [transform reference](../transforms/_index.md) for declaration fields.
The server reports `pending` while a transform activation is publishing.

## Complete metadata documents

`POST /metadata/documents` accepts a JSON array of full subject URIs and returns
an object mapping each URI to its complete document in the internal typed JSON
encoding. `AcquiriumClient.metadata_documents(subjects)` decodes it to ordinary
Python values, preserving dates, null positions, and empty containers. User JSON
inside the `metadata` namespace retains arbitrary string keys. This endpoint
reads asserted source documents independently of inference and delivers pending
experiment metadata writes first. Unknown subjects have empty documents.

`POST /metadata/asserted` accepts the same subject list and returns the property values and their asserting sources.

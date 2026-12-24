---
title: HTTP API
---

This is a reference for the HTTP endpoints the acquirium server exposes
(default `http://127.0.0.1:8000`).
The Python client covers all of these; use the raw endpoints when scripting
against the server directly.

Timestamps are ISO 8601 strings (e.g. `2026-01-01T00:00:00Z`). Errors return
HTTP 400 with a JSON body `{"detail": "<message>"}`. Unknown drivers, apps,
and experiment runs return 404.

The server does not check who sends a request. To require an access token,
place a reverse proxy in front of it. The Python client sends its `token` as
the header `Authorization: Bearer <token>`.

---

## System

### `GET /health`

Returns `{"ok": true}` when the server is running.

Health precedes driver setup and installation of the configured transforms
and actors. Use `GET /startup` to check the initial attempt.

### `GET /startup`

`installed` becomes true when startup finishes its attempt. Check `error`
and `failure` for startup errors. The `deployment` field describes the current
transforms and actor processes. The `result` field records the most recent
installation response. A successful retry sets `resolved` after a startup error.

### `POST /reload`

Send `{"dry_run": true}` to preview or `{}` to install. The response includes
`transforms`, `actors` and `conflicts`. Review any location changes before
sending `{"allow_replacement": true}` to approve them for one reload.

- HTTP 202 includes the accepted plan receipt and leaves current actors
  running. Retry after publication to finish the installation.
- HTTP 200 can include setup failures in `actors.failed` alongside successful
  changes. In that case `ok` is false. Healthy actors keep running.
- HTTP 400 indicates invalid configuration. HTTP 409 indicates an
  unapproved replacement. HTTP 500 can indicate a partial installation.
  Check `detail.stage` and `detail.changes` before retrying.

See [Deploying transforms](../transform-deployment.md) for the Python and
CLI interfaces and [Actors and timers](../actors.md) for checkpoint behavior.

### `POST /observations/build`

After publication, send the returned `transforms.epoch` and
`transforms.generations` as `epoch` and `generations`. This checks only the
affected scopes and their readers. For all scopes of one transform, send
`single: true` with that name and its generation from the transform summary.
Poll while `state` is `evaluating` or `building`. Only `caught_up` means the
target is complete. Inspect `blockers` for `blocked`. A `removed` or
`superseded` target is no longer valid.

### `GET /graph_version`

Returns the store-owned source-data generation and the state of the derived
query cache.
Set `fresh=true` to wait for the query cache to reflect preceding graph edits.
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
[`exact_only`](configuration.md#exact-only-matching): both indexes still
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

`format` accepts `turtle`, `n3`, `xml`, `trig`, `nquads`. `source_id` is required: use the reserved `plant` source for the shared plant model, otherwise use the owning driver or app source ID. `replace: true` replaces only that owner's graph.

**Response** `{"ok": true, "embedding_ready": true}`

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
      {"s": {"type": "uri", "value": "urn:example#foo"}, ...}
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

The update is scoped to that owner's graph, so it cannot touch the plant model or another source's triples unless `source_id` names it. Drivers and apps use their own `sparql_update()` helper, which supplies the owner for them. The client's `insert_metadata()` is one such update, sent with the reserved `metadata` source; there is no separate endpoint for it.

The server compares the graph's `owl:imports` and `owl:Ontology` triples before and after the update and recomputes the ontology closure only when they changed. After the update it removes, from the `metadata` source graph, every triple whose subject or URI object no longer appears in any other graph.

**Response** `{"ok": true, ...}`

---

## Timeseries ingestion

### `POST /streams/register`

Registers a batch of source streams and their graph metadata. The body is a
JSON list of registrations with the fields `Acquirium.register_streams()`
takes. Values are plain JSON. A value that needs an RDF type is a JSON-LD
value object: `{"@id": iri}` for a URI, `{"@value": text, "@type": datatype}`
for a typed literal or a date, and `{"@value": text}` or
`{"@value": text, "@language": tag}` for text that must stay a literal. The
keys of `properties` are predicate IRIs.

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

Validation conflicts return HTTP 400 before graph writes. A successful
response includes `ok`, `warnings`, `changed` and `unit_conflicts`. Each conflict
identifies the source and stream, the supplied unit and the retained unit.
The server preserves an explicit correction across registration. A batch
containing a blocked stream returns 409 without registering any streams.

### Stream deletion

Send a JSON object with `source_id` and `stream_name` to
`POST /streams/delete/preview`. Review the physical readings, graph edits,
affected calculations and drivers. To confirm, send the same fields with
the returned `expect` and a unique, nonempty `request_id` to
`POST /streams/delete`. A stale preview returns 409. Retry a lost reply with
the original ID. Inspect the returned status for an interrupted step.

`GET /streams/deleted` lists outstanding deletions. Filter by `source_id` or
supply `since` with an earlier lifecycle revision to include changes since
that revision. To release a name, send its source, stream name, original
deletion ID as `deletion`, and a new `request_id` to `POST /streams/undelete`.
See [retiring a stream](../client/streams.md#retire-a-source-stream) for
ownership restrictions and recovery.

### `POST /insert_timeseries`

Insert observations for one or more streams. Request body is a JSON array; a single-stream insert is a one-element list.

**Request body**

```json
[
  {
    "source_id": "plant-historian",
    "stream_name": "TI-101",
    "request_id": "ti-101-20260101-0000",
    "replace": false,
    "values": [
      ["2026-01-01T00:00:00Z", 21.5],
      ["2026-01-01T00:01:00Z", "Manual Control"]
    ]
  }
]
```

| Field | Required | Description |
| --- | --- | --- |
| `source_id` | yes | Registered datasource identifier |
| `stream_name` | yes | Source-local stream name |
| `replace` | no (default `false`) | Replace this stream with exactly the supplied rows; an empty `values` list clears it. The replacement and clear share one request |
| `request_id` | yes | Stable identifier within a source. Reuse with the same payload after a lost reply |
| `values` | yes | List of `[timestamp, value]` pairs |

**Response** includes `ok`, `rows_inserted` and `receipts`. Each group sharing a source and request ID receives a receipt with its sequence, acceptance, publication and any error. The query parameter `wait` defaults to 30 seconds for source publication. Use zero to return after durable admission.

### `POST /insert_timeseries_arrow`

High-throughput insert via Apache Arrow IPC stream. The request body is a binary Arrow stream with columns `source_id`, `stream_name`, `ts`, and `value`. Rows are partitioned by `source_id` and dispatched in bulk.

**Content-Type** `application/vnd.apache.arrow.stream`

Supply the `X-Acquirium-Request-Id` header. The response and `wait` parameter follow the JSON insert contract.

### `GET /engine/snapshot`

Pass a receipt sequence as `after` to wait for live evaluation. Set
`built=true` to include eligible builds. The default timeout is 30 seconds.
Inspect `failures` for outstanding work. The latest snapshot supplies both
`epoch` and `evaluated`. Compare derived readings at the former with sources
at the latter. A timeout returns 408 and leaves the accepted work in progress.

---

## Timeseries query

### `GET /timeseries`

Use `GET /timeseries` for one URI or `POST /timeseries` for several.
Both return one Apache Arrow IPC stream (`application/vnd.apache.arrow.stream`),
including a schema when the selection is empty.

### `POST /timeseries`

Send a JSON object with a nonempty `uris` array in place of the GET query
parameter `uri`. The other fields are shared.

| Parameter | Default | Meaning |
| --- | --- | --- |
| `uri` (GET) or `uris` (POST) | required | Stream reference or property URI, or a list of them |
| `view` | `canonical` | Ready canonical stage, original input (`raw`), or the selected physical stage (`stored`) |
| `epoch` | latest published | Snapshot for resolving the view, value kinds and all readings |
| `after` | omitted | Wait for live evaluation through this request sequence |
| `start`, `end` | unbounded | ISO 8601 timestamps, inclusive start and exclusive end |
| `start_ns`, `end_ns` | omitted | Integer UTC nanoseconds since the Unix epoch, each overriding its corresponding ISO bound |
| `limit` | unlimited | Maximum rows per URI after value filtering, including zero |
| `order` | `asc` | Oldest first (`asc`) or newest first (`desc`) within each URI |
| `value_mode` | `default` | [Which values to return](../../explanation/values.md#numbers-and-text) |

The URI identifies what you requested. The view selects the values, the
snapshot fixes when the selection is evaluated, and the value mode determines
their representation. An expired epoch or one preceding `after` fails with
HTTP 400. An explicit epoch never advances to a newer snapshot.

**All POST reads and typed GET reads** return `ts` (timestamp[ns, UTC]),
`uri` (UTF-8), `number` (nullable Float64) and `text` (nullable UTF-8).
Each observation sets one value column. The URI stays the requested URI
even when a canonical stage supplies the values or falls back during backfill.
Distinct URIs resolving to one stage each get its readings. Repeated identical
URIs count once. Rows for different URIs can interleave. Empty or unknown
streams contribute no rows.

**Other GET modes** retain `ts` (timestamp[ns, UTC]), `value` (Float64 or
UTF-8) and `uri` (the resolved physical stream).

With an `AcquiriumClient`, read one frame or iterate over a longer history.

```python
epoch = client.engine_snapshot()["epoch"]
frame = client.timeseries_df_many(
    uris, value_mode="typed", view="canonical", epoch=epoch,
    start_ns=lower, end_ns=upper,
)
for page in client.timeseries_batches(uris[0], value_mode="typed", view="stored", epoch=epoch):
    print(len(page))
```

`timeseries_df(uri, ...)` and `timeseries_batches(uri, ...)` use GET.
All three methods use half-open ranges. In contrast, the higher-level
`Stream.dataframe(end=...)` includes the entire final microsecond.

### `POST /timeseries_info`

Return metadata for a list of stream URIs in one request. This is what makes a `DataObject` able to report its row count and time range without fetching any values.

**Request body** `{"uris": ["urn:acquirium#399ce39c-...", ...]}`

**Response** a map of URI → stream info:

```json
{
  "urn:acquirium#399ce39c-...": {
    "table": "timeseries",
    "row_count": 5892,
    "earliest": "2026-08-05T16:28:39.137381+00:00",
    "latest": "2026-08-07T22:53:38.669786+00:00"
  }
}
```

A stream that was never written to reports `row_count: 0` with null bounds.

---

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

### `POST /units/correct`

Correct the unit a stream, or a property and the streams that read it, is read in. Stored values do not change. See [Units](../../explanation/units.md#correcting-a-unit).

```json
{"node": "urn:acquirium#ec8b5c2b-fd8a-5569-ba4a-836757d27b08", "unit": "http://qudt.org/vocab/unit/DEG_C", "relabel": true}
```

`node` is a stream reference or a property URI. `unit` is a unit URI or text, or `null` to clear the unit. `relabel` must be `true` when the streams have stored readings; it is not saved. Writes to those streams wait while the server checks for readings.

**Response** `{"ok": true, "changed": bool, "target": ..., "streams": [...], "before": ..., "after": ..., "recorded": n}`, as [`correct_unit`](../client/metadata.md#acquiriumcorrect_unit) describes.

409 `unit_relabel_required` (in `detail.error`) means the streams have stored readings and `relabel` was not `true`. 404 `unit_target_without_streams` means `node` is neither a stream nor a property with streams. 400 means the correction is not allowed, for example a unit that does not convert to the property's, or a unit the plant model gives. Neither writes anything.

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
  "from":    {"uri": ".../PSI", "label": "Psi", "symbol": "psi", "multiplier": 6894.757293168362, "offset": 0.0, ...},
  "to":      {"uri": ".../BAR", "label": "Bar", "symbol": "bar", "multiplier": 100000.0,          "offset": 0.0, ...},
  "factors": {"from_uri": ".../PSI", "to_uri": ".../BAR",
              "from_multiplier": 6894.757293168362, "from_offset": 0.0,
              "to_multiplier": 100000.0, "to_offset": 0.0, "compatible": true}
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

## Actors

See [Actors and timers](../actors.md) for callback semantics and recovery.
`GET /actors` lists child status, including setup failures.
`GET /actors/{name}/logs` reads the child log using `lines` or a byte `offset`.
Children restore from `GET /actors/{name}/checkpoint` and submit a checkpoint
and all outputs in one `POST /actors/{name}/transition`. Input reads use the
ordinary grouped timeseries endpoint with typed values at the callback epoch.

## Drivers

See the [driver reference](../drivers/_index.md) for what a driver is and how it is configured.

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

Signal a driver to stop, then give the child process up to 10 seconds to finish its tick and run its shutdown hooks.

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

A running child with a collection or submission failure or suspended streams
is `degraded`. The `suspended` count excludes streams that keep a corrected
unit. Those streams count toward `unit_warnings` and continue collecting.
An exited child is `stopped` or `failed: exit code <code>`.

### `GET /drivers/inspect`

Pass the driver `name` to retrieve process details, declared sources, stream
counts and the latest [activity report](../drivers/configuration.md#driver-status).
The `suspended` list includes each deletion ID and skipped row count.
The `unit_conflicts` list reports supplied and retained units.
An unknown driver returns 404.

### `GET /drivers/{name}/logs`

Pass `lines` to read a tail or `offset` to resume at a byte position.
The response includes `text` and the next `offset`. A missing log returns 404.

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
Registration, samples, revisions, artifact ownership, observations, and resolved
graph intent commit together. Invalid entries reject the whole SQL batch.
See [batch recording forms](../experiments/_index.md).

`POST /experiments/metadata/sync` takes `{}` and returns
`{"ok": true, "unpublished": []}` after delivering the durable outbox and
completing scheduled declaration upgrades. `unpublished` is an always-empty
compatibility field. Delivery and document-read failures propagate; the server
does not rebuild acknowledged metadata from SQL. Restore missing authoritative
graphs with their matching backup. The Python interface synchronizes
automatically. See [storage migration and recovery](storage-migrations.md).

## Apps

An app definition is the JSON built by `Deployment.from_class`: its name,
importable entrypoint, executable digest, output declarations, parameters, and
window and scheduling attributes. See the [app reference](../apps/_index.md) for the
complete schema.

### `GET /apps`

List every stored deployment, including apps whose query has no matches or
whose latest plan failed. Each summary contains `name`, `entrypoint`,
`grouping`, `status`, `binding_count`, `binding_statuses`, `graph_revision`,
`plan_current`, and `error`.

**Response** `{"ok": true, "apps": [...]}`

### `GET /apps/{name}`

Return the same summary for one deployment plus its stored `definition`,
normalized `output_schemas`, and latest compiled `bindings`. This endpoint
only reads the current state; it does not import code, refresh the plan, or run
a transform. An unknown name returns 404.

**Response** `{"ok": true, "app": {...}}`

### `PUT /apps/{name}`

Validate and deploy an app definition. The definition's `name` must match the
path. Redeploying the same name selects the new immutable definition.

**Response** `{"ok": true, "name": "...", "status": "deployed"}`

### `POST /apps/check`

Compile an app, read its retained inputs, and run its transform without saving
the deployment, outputs, progress, or revisions. The request body is an app
definition.

| Query parameter | Description |
| --- | --- |
| `limit` | Keep only the first N returned rows from each output |
| `search_path` | Server-side directory used to import an otherwise unavailable app module |

**Response** `{"ok": true, "app": "...", "graph_revision": 1, "bindings": [...]}`

### `DELETE /apps/{name}`

Remove a deployment and forget its progress and pending work. Retained derived
history is not deleted. An unknown name returns 404.

**Response** `{"ok": true, "name": "...", "status": "removed"}`

### `POST /apps/{name}/reprocess`

Schedule a retained interval for recomputation. `start` and `end` are required
ISO 8601 query parameters. An unknown app returns 404; an invalid interval
returns 400.

**Response** `{"ok": true, "name": "...", "status": "reprocessing", "bindings": 3}`

### `GET /materialization/dag`

Return the active materialization graph as nodes and links, including the
dependencies between bindings and their current execution state.


## Complete metadata documents

`POST /metadata/documents` accepts a JSON array of full subject URIs and returns
an object mapping each URI to its complete document in the internal typed JSON
encoding. `AcquiriumClient.metadata_documents(subjects)` decodes it to ordinary
Python values, preserving dates, null positions, and empty containers. User JSON
inside the `metadata` namespace retains arbitrary string keys. This endpoint
reads asserted source documents independently of inference and delivers pending
experiment metadata writes first. Unknown subjects have empty documents.

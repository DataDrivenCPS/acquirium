---
title: HTTP API
---

This is a reference for the HTTP endpoints the acquirium server exposes
(default `http://127.0.0.1:8000`).
For Python examples, start with the [client reference](../client/_index.md).
Use these endpoints when scripting against the server directly.

Timestamps are ISO 8601 strings (e.g. `2026-01-01T00:00:00Z`). Errors usually return
`{"detail": "<message>"}`. Some operations return structured details with an error code. A bad request returns 400. Unknown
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

### `GET /status`

Returns `observed_at`, `reachable`, `uptime`, `engine`, `startup`,
`actors`, `drivers`, `transforms`, `issues`, `errors` and `unavailable`.
`errors` contains the entries in `issues` with severity `error`.
A failed component leaves a null section and an explanation in
`unavailable`. The other sections remain usable. See
[operational checks](cli.md#acquirium-status) for exit codes.

Use `GET /status?verbose=true` to include `server` (versions and runtime),
`resources` (effective settings) and `memory` (server and descendant RSS
in bytes). The client adds its own runtime details locally. Read
`engine.layout` for the storage format.

### `GET /graph_version`

Returns the source data generation and the state of the derived query cache.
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

### `POST /sparql_json`

The Python client sends a JSON body because resolved traversal queries can
exceed URL length limits. A SELECT returns `columns`, `rows` and `datatypes`.

`rows` holds every cell as text. `datatypes` is a matrix of the same shape naming what each cell is: `"iri"` for a node, the XSD datatype IRI of a typed literal (`http://www.w3.org/2001/XMLSchema#integer`, `...#date`, ...), `null` for a plain string or an unbound cell. The Python client's `metadata()` parses typed values from it.

| Parameter | Default | Description |
| --- | --- | --- |
| `query` | required | SPARQL query string |
| `include_dependencies` | `true` | Include ontology/shape triples in the query graph |
| `wait_for_fresh` | `false` | If true, wait for pending inference after graph writes. Otherwise return the last complete published graph while rebuilding. |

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

**Response** `{"ok": true, "warnings": [...], "changed": bool, "unit_conflicts": [...]}`. `warnings` lists what was not applied, such as text that matched no unit or a value a property kept. `changed` says whether the graph needed a write. `unit_conflicts` lists the streams whose unit was corrected with [`POST /units/correct`](#post-unitscorrect) and whose registration gave another unit: each has `source_id`, `stream_name`, `supplied` and `retained` (the kept unit, `null` after a clear). Those streams keep the corrected unit and are registered otherwise. A transform reconciliation failure adds `transform_reconciliation_error`, as for `/insert_graph`.

### Deleted streams

During deletion, registration and writes return 409 `stream_deleting`.
Retry the whole batch with its original request ID. After completion,
register the stream again before writing. An insert with a missing
registration returns 400 `stream_unregistered`.

### `POST /streams/delete/preview`

What deleting a stream would do, changing nothing. The body names the stream: `{"source_id": ..., "stream_name": ...}`, or `{"stream": ...}` with a stream URI, a point URI linked to one stream, or a name only one source has. An ambiguous name returns 400 listing the sources.

**Response** `stream` (URI, source, name, engine ID, whether registered), `readings` (`row_count`, `earliest`, `latest`), `deletion` (an unfinished deletion, if any), `graph` (`remove`: the triples; `points`: each property and whether it is removed or kept, and why), `canonical` (replacement stages reading through it), `transforms` (a [deployment preview](#transforms)), `drivers`, `notice`, and `expect`. A transform output returns 400 naming the transform.

### `POST /streams/delete`

Delete a stream. The body names it as for the preview, with optional `request_id` and `expect` (the preview's). A request ID already used returns that deletion's record.

**Response** the deletion record: `request_id`, `stream_uri`, `source_id`, `stream_name`, `status` (`deleted` or `failed`), `step`, `engine_id`, `error`, `requested_at`, `deleted_at`. A `failed` deletion keeps the stream blocked; the same call resumes it.

409 `deletion_preview_stale` means the graph or plan changed since `expect`, and carries the new `preview`. 409 `stream_identity_changed` means the name belongs to another stream than the one previewed.

### `GET /streams/deleted`

Returns `{"streams": [...]}` with pending, failed and completed requests,
newest first. Filter by `source_id`. A completed request does not reserve
the name.

---

## Readings and epoch engine

| Endpoint | Contract |
| --- | --- |
| `POST /resolve_storage_keys` | Resolve property and stream URIs at an optional epoch. Ambiguous properties fail |
| `POST /stream_views` | `{uris: [...], epoch: optional}` returns the epoch and each reference's `current` and `raw` streams, with unit metadata when available |
| `POST /sparql_snapshot` | Resolve SPARQL bindings and stream views at one published epoch |
| `POST /insert_timeseries` | JSON list of `{source_id, stream_name, request_id, values, replace: false}`; items sharing a `request_id` form one atomic request, and `replace` makes that stream hold exactly `values` |
| `POST /insert_timeseries_arrow` | Arrow `source_id, stream_name, ts, value`; required `X-Acquirium-Request-Id` |
| `POST /delete_timeseries` | `{source_id, stream_name, timestamps: [UTC-ns], request_id}` |
| `GET /timeseries` | [Read one stream](#get-timeseries) as Arrow |
| `POST /timeseries` | [Read a group](#post-timeseries) at one epoch, or [reduce it](#reduce) to buckets, shared times or changes |
| `POST /timeseries_info` | `{uris: [...], view: "canonical", epoch: optional, after: optional}` to counts and UTC bounds after the supplied sequence. For a property with several streams, a time that two of them share counts twice |
| `POST /timeseries_exists` | Same read selectors; returns `{uris: [...]}` with rows present |
| `GET /engine/status` | Admission, publication and evaluation progress, backlog, faults and process information |
| `GET /engine/snapshot` | Published epoch, applied sequence, complete active plan, per-operator failures. Returns once the plan reflects the metadata graph as of the request; while a transform install is under way it waits up to 30 s, and `plan_current` is `false` if the plan is still behind |
| `POST /engine/retry` | Request another attempt for failed operators |
| `PUT /engine/migration` | Begin or resume deferring the first seal of source spans across restarts |
| `DELETE /engine/migration` | Wait for evaluation and release the deferral after verification |

[The migration command](copy-readings.md) manages both requests. Neither
takes a body. Both return 409 if a different source import is active.
Releasing the deferral lets background storage maintenance proceed.

Timeseries reads accept `view="canonical"` (the last canonical stage) or `"raw"`
(the chain's original input). The internal `"stored"` view reads the
requested physical stream as is.
`GET /timeseries` uses query parameters. `/resolve_storage_keys`,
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

`GET /engine/status` reports the published epoch, admitted and applied
request sequences, current backlog, retention point, and any engine fault.
`process.peak_rss_bytes` reports the server process's peak resident memory
where available. `GET /engine/snapshot` reports the plan and stream failures
at the captured epoch.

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
parameter `uri`. The other fields are shared, except `streams` and `reduce`,
which only POST has. A field that is not listed here fails with HTTP 422.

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
| `streams` (POST) | omitted | `{uri: [stream, ...]}`: the streams to read for some of the `uris`, in place of their own |
| `reduce` (POST) | omitted | [Return buckets, shared times or changes](#reduce) in place of readings |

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

**A property with several streams** is read as one history in time order, as
when a column of a log file was renamed. Where two streams have a reading at
the same time, the stream that was read last counts. `limit` and `order` apply
to the whole history. Streams in different units fail with HTTP 400, and so do
streams of numbers and of text in the `default` mode. Use `streams` to read only
some of them. A key of `streams` can also be a name of your own, listed in
`uris`, to ask for one stream twice.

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

#### `reduce`

The server computes these values from the stored readings between the bounds.
The response has the columns of every POST read. Its rows come by URI, in the
order of `uris`, and `limit` and `order` apply to the reduced rows.

```json
{
  "uris": ["urn:plant/flow", "urn:plant/level"],
  "start": "2026-01-01", "end": "2026-01-08",
  "reduce": {
    "kind": "align", "every": "5m",
    "agg": {"urn:plant/flow": "mean", "urn:plant/level": "interpolate"}
  }
}
```

| `kind` | Rows |
| --- | --- |
| `resample` | One value per bucket of `every`. A bucket without readings has no row |
| `align` | A value for every URI at the same times. A time without a value has a row with neither `number` nor `text` |
| `changes` | The first reading and each later one whose value differs from the one before. It has no other fields |

| Field of `reduce` | Default | Meaning |
| --- | --- | --- |
| `every` | required | Width of a bucket or step between two times, such as `10s`, `5m` or `1h30m`; at most `36500d` |
| `agg` | `mean` | `mean`, `min`, `max`, `sum`, `count`, `first`, `last`, `median`, `mode` or `closest`; for `align` also `interpolate` |
| `origin` | `0` | A bucket edge or grid time: UTC nanoseconds or an ISO 8601 timestamp |
| `label` | `center` | `left`, `center` or `right` |
| `fill` (`align`) | `null` | `ffill`, `interpolate`, a number, or `null` to leave empty times empty |

`agg` and `fill` can be an object with one value for each requested URI. It must
name them all. [`DataObject.resample`](../query/data-object.md#dataobjectresample)
and [`DataObject.align`](../query/data-object.md#dataobjectalign) explain the
options.

Text allows `count`, `first`, `last`, `mode` and `closest`, filled with `ffill`
or `null`. `resample` and `align` read either numbers or text, so `value_mode`
must not be `coalesce` or `typed`. `changes` accepts `typed`, which finds changes
between numbers and text too. Values are in the unit of the stream. A request that
cannot be computed fails with HTTP 400 before any row is sent.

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

## Actors

See [Actors and timers](../actors.md) for callback semantics and recovery.
`GET /actors` lists child status, including setup failures.
`GET /actors/{name}/logs` reads the child log using `lines` or a byte `offset`.
Children restore from `GET /actors/{name}/checkpoint` and submit a checkpoint
and all outputs in one `POST /actors/{name}/transition`. Input reads use the
ordinary grouped timeseries endpoint with typed values at the callback epoch.

## Drivers

`GET /drivers/{name}/logs` reads the process log by line count or byte offset.

The `acquirium driver` CLI group is a thin wrapper over these endpoints. See the [driver reference](../drivers/_index.md) for what a driver is and how it is configured.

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

Signal a driver to stop, wait up to 10 seconds for the current tick, run its `stop()`, flush what is buffered, then end its process.

**Request body** `{"name": "ro-skid"}`

**Response** `{"ok": true, "name": "ro-skid", "stopped": true}`

`stopped: false` with an `error` means the driver did not exit within the window and its process was killed anyway. An unknown name returns 404.

### `GET /drivers/list`

List the drivers running on this server. Takes no parameters. Each driver has `streams` (`active` and `total` declared), and `unit_warnings`, the number of its streams that keep a corrected unit the driver's declaration contradicts. Those streams are still collected and count as active.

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

`status` is `running`, `degraded` while some of its streams are deleted, `stopped`, or `failed: exit code <code>`. A unit warning does not make a driver `degraded`.

### `GET /drivers/inspect`

`?name=NAME`: one running driver, as in the list, with `sources` and `unit_conflicts`: each stream that keeps a corrected unit, with `source_id`, `stream_name`, `supplied` and `retained`. A unit conflict clears when the driver registers the stream with the corrected unit, or without one. A running driver registers its conflicting streams again after the graph changes, so a later correction to the driver's unit also clears it. An unknown name returns 404. Health lives in the driver process and starts again when it restarts.

---

## Experiments

The experiment endpoints create Studies, declare variables, start runs, and
record values or stream references. The HTTP API calls a Study a `template`.
See the [experiment endpoint table](../experiments/_index.md) for the full list
and the [recording guide](../../how-to/record-experiments.md) for Python examples.

Use these endpoints for all runs and observations, including selections
by run ID from the graph query builder.

- `POST /experiments/templates/{template_id}/runs/query`
- `POST /experiments/templates/{template_id}/observations/query`

Example request body:

```json
{
  "run_ids": ["saved-run-id"],
  "status": "succeeded"
}
```

Send `{}` to list all records in a study. Both endpoints accept `status`,
`started_after`, `started_before` and a `metadata` object. Each metadata
field must match its complete saved value.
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
`{"ok": true}` after delivering the durable outbox.
Delivery and document-read failures propagate; the server
does not rebuild acknowledged metadata from SQL. Restore missing authoritative
graphs with their matching backup. The Python interface synchronizes
automatically. See [storage upgrades and backups](storage-migrations.md).

## Transforms

- `GET /transforms` returns summaries with integer `instances` and `instance_statuses` counts. Optional `name` filters the list.
- `POST /observations/build` checks `epoch` and `generations` from the install report. For one summary, send its target epoch, the name mapped to its generation and `single: true`.
- `GET /observations/transforms/{name}` accepts `kind=history` or `kind=activity`, optional `scope`, exclusive `after` epoch and `limit` (1–256).
- `GET /observations/versions` accepts `stream`, optional `epoch`, `after`, `start`, `end` (UTC nanoseconds) and row `limit` (1–10,000).
- `GET /transforms/{name}` inspects one installed transform: its declaration and each instance's bindings and outputs. Filter with `status` or `scope`, and omit the declaration with `definition=false`.
- `POST /transforms/scopes` returns the scope identifiers of an installed name or proposal. See [simulation reads](#simulation-reads).
- `POST /transforms/simulation` streams one scope's inputs and optional stored results to the client. See [simulation reads](#simulation-reads).
- `POST /transforms/preview` reports what installing `{"transforms": [...]}`, a list of compiled declarations, beside the installed transforms would do, for those transforms and every installed one the change removes or reaches downstream. The fields are described in [Previewing a change](../transforms/deploying.md#previewing-a-change). It calculates and installs nothing, and answers 400 with the error when a declaration fails. `client.preview` compiles `aq.Transform` and `aq.CanonicalTransform` instances into this form.
- `POST /reload` reads the server's configuration file again and installs its `[[transforms]]` and `[[actors]]`. Check `actors.failed` for individual setup failures after plan publication. See [installation outcomes](../transforms/deploying.md#installation-outcomes). After installation the transform report includes the publication epoch, sequence, published_receipt when a request was needed, and generations for affected builds. A 202 response carries a pending receipt. Retry after publication to reconcile actors. With `{"dry_run": true}` it reports the changes instead, with `conflicts`. `{"allow_replacement": true}` accepts this reload's declaration conflicts. A refused reload answers with `detail` holding the report: `error` (`declaration_conflict` 409, `duplicate_declaration` 400, `invalid_declaration` 400, `deployment_failed` 500), `message`, `stage` (`rejected`: nothing changed; `failed`: changes had begun), `declaration` (the failing entry: `kind`, `name`, `spec`, `location`, `config`, `file`, `line`, `code`, `error`, `input`, `scope`, `expected`, `remedy`), `conflicts` (each `kind`, `name`, `installed`, `proposed`; `installed` is `null` when not recorded), `changes` and `deployment` (`transforms`, `pending`, `actors` `running` and `stopped`). See [When a reload is refused](../transforms/deploying.md#when-a-reload-is-refused).
- `POST /transforms/recompute/preview` reports what recomputing `{"name", "scopes", "ranges"}` would do per scope, with an `expect` to confirm it. Each scope's `potential` is what it may evaluate past its ranges (a transform that reads its own output), and `downstream` lists every reader the recomputation reaches, each once, with its `potential` (`anchors`, `windows`, `input_rows`, `uncertain`), `sequential`, `earliest` and `via`. `windows` totals the direct work and `potential_windows` the rest; potential work runs only where results change. `scopes` and `ranges` (pairs of nanoseconds or ISO text, `null` for an open end) default to every scope and all history. It evaluates nothing.
- `POST /transforms/recompute` admits the same selection with an optional `request_id` and `expect`, and returns its status. 409 `recompute_selection_mismatch` refuses it when its transform, scopes or ranges differ from those `expect` was previewed for, after both are normalized (scopes sorted, overlapping or touching ranges merged); 409 `recompute_target_changed` refuses it when an instance `expect` named was removed or replaced under the same name, even by an identical definition; otherwise 409 `recompute_preview_stale` carries a fresh `preview` when the graph or the plan changed since `expect`. Nothing is admitted on any of them. Without `expect` the selection is admitted as sent. Unknown transforms and scopes, empty or reversed ranges and a failed instance named alone answer 400.
- `GET /transforms/recompute/{request_id}?wait=SECONDS` returns a recomputation's progress: `state` (`admitted`, `pending`, `complete` or `failed`) and per instance its `state`, requested, completed, remaining and superseded ranges, `windows` (`evaluated`, exact and fixed once the instance is complete, and `remaining`, at most that many left, `null` when it cannot be estimated) and `reason`. `wait` (at most 30) first waits for it to finish.
- `POST /transforms/{name}/pause?wait=SECONDS` pauses every scope of a transform and returns `{"transform", "state", "since"}` once the pause is stored: `state` is `pausing` while work that was evaluating it publishes, then `paused`, and `since` is the epoch that paused it. `wait` (at most 30) first waits for `paused`. Pausing a paused transform changes nothing. An unknown transform answers 404.
- `GET /transforms/{name}/pause?wait=SECONDS` returns the same status, `running` when not paused; `wait` waits while it is `pausing`.
- `POST /transforms/{name}/resume` resumes a paused transform once the resume is stored and returns its status, without waiting for the catch-up. Resuming a running transform changes nothing; an unknown transform answers 404.
- `GET /transforms` and `GET /transforms/{name}` report a paused transform with status `pausing` or `paused` (`failed` still wins), `paused: {"state", "since"}`, and its instances `paused`; a transform held behind one lists it in `paused_upstream`, and so do its held instances.
- `GET /startup` returns `installed`, `error`, `failure`, `resolved` and the current `deployment`. Check `failed_drivers` when present. An attempt can finish with `installed: true` and an error. See [installation outcomes](../transforms/deploying.md#installation-outcomes).

See the [transform reference](../transforms/_index.md) for declaration fields.
The server reports `pending` while a transform activation is publishing.

### Simulation reads

`POST /transforms/scopes` takes `{"transform": ..., "ready_only": false}`.
`transform` is an installed name or the binding fields of a compiled
declaration (the declaration with `function` omitted). The response is a
JSON list of scope identifiers. Set `ready_only` to true to omit scopes
with waiting or ambiguous bindings, regardless of execution progress.

`POST /transforms/simulation` accepts the following JSON fields.
[`client.simulate`](../client/transforms.md#simulate) builds the request.

| Field | Meaning |
| --- | --- |
| `transform` | Binding fields of the proposed declaration, without code |
| `scope` | One scope identifier, optional for a unique match |
| `ranges` | Optional half-open anchor pairs in UTC nanoseconds or ISO text, `null` for an open end |
| `baseline` | Optional installed name to read at the same scope |

An unknown baseline, missing instance or unresolved scope returns 400. A
graph revision change during binding resolution returns 409. Neither
endpoint installs anything or asks a worker to run.

The response is one Arrow IPC stream. The first, empty batch carries
schema metadata `simulation`, a JSON object with the published `epoch`,
`scope`, resolved `parameters`, input `bindings` and effective `ranges`.
The optional `baseline` gives the name, output streams and port kinds.
Its `incomplete_from`, if present, is the first potentially incomplete
anchor in nanoseconds or `null` when no anchor is current.

The next batches carry physical input readings, ending with an empty
batch. When requested a second section carries stored output readings,
also terminated by an empty batch. Both use `stream` (string), `time`
(UTC nanoseconds), `value` (float64) and `text` (string). A section
covers disjoint successive time slices without splitting an instant.
One snapshot supplies both sections and is released when the stream
finishes or closes. Parameter overrides, calculation and comparison
happen in the calling Python process.

## Complete metadata documents

`POST /metadata/documents` accepts a JSON array of full subject URIs and returns
an object mapping each URI to its complete document in the internal typed JSON
encoding. `AcquiriumClient.metadata_documents(subjects)` decodes it to ordinary
Python values, preserving dates, null positions, and empty containers. User JSON
inside the `metadata` namespace retains arbitrary string keys. This endpoint
reads asserted source documents independently of inference and delivers pending
experiment metadata writes first. Unknown subjects have empty documents.

`POST /metadata/asserted` accepts the same subject list and returns the property values and their asserting sources.

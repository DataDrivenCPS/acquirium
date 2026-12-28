---
title: Streams
---

A stream is one series of timestamped values. It is identified by a `source_id` and a `stream_name`, and Acquirium derives its `stream_uri` from the two. A stream must be registered before values are inserted into it. Registration also links the stream to a property in the graph and records metadata such as the unit.

See the [Querying Data tutorial](../../tutorials/querying-data.md#reading-one-stream)
for an example of reading a known stream.

| Item | Purpose |
|---|---|
| [`Acquirium.register_streams`](#acquiriumregister_streams) | Register streams and their metadata |
| [`Acquirium.read`](#acquiriumread) | Read several streams at one snapshot |
| [`Acquirium.stream`](#acquiriumstream) | Return a handle for one stream |
| [`Acquirium.reference_uri`](#acquiriumreference_uri) | The `stream_uri` of a `source_id` and `stream_name` pair |
| [`Acquirium.preview_stream_deletion`](#acquiriumpreview_stream_deletion) | What deleting a stream would do |
| [`Acquirium.delete_stream`](#acquiriumdelete_stream) | Delete a source stream |
| [`Acquirium.deleted_streams`](#acquiriumdeleted_streams) | Deletion history and progress |
| [`Stream`](#stream) | Handle for one stream |
| [`Stream.between`](#streambetween) | Select a time range of a stream |
| [`Stream.dataframe`](#streamdataframe) | Read the values of a stream |
| [`Stream.insert_metadata`](#streaminsert_metadata) | Attach metadata to a stream |
| [`StreamInterval`](#streaminterval) | A stream between two times |
| [`StreamInterval.dataframe`](#streamintervaldataframe) | Read the values in the interval |

The examples on this page start from a graph that holds one pump with a flow property:

```python
import acquirium as aq

acq = aq.init()
acq.insert_graph("""
@prefix ex: <urn:ex:> .
@prefix s223: <http://data.ashrae.org/standard223#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .

ex:pump-1 a s223:Pump ;
    rdfs:label "Pump 1" ;
    s223:hasProperty ex:pump-1-flow .
ex:pump-1-flow a s223:QuantifiableObservableProperty ;
    rdfs:label "Pump 1 flow" .
ex:tank-1 a s223:Equipment ;
    s223:hasProperty ex:tank-1-temp .
ex:tank-1-temp a s223:QuantifiableObservableProperty .
""", source_id="plant")
```

## `Acquirium.register_streams`

```python
Acquirium.register_streams(streams)
```

Registers one or more streams. Each stream is a dictionary. Registering a stream that already exists adds to what is known about it, so the call can be repeated.

The call is one request. The server checks every stream in it before writing any, so when one raises `ValueError`, nothing from the call is written. A stream can be read and written as soon as the call returns.

**Parameters**

- `streams` (iterable of `dict`): one dictionary per stream, with the keys below.

Keys of a stream dictionary:

- `source_id` (`str`, required): name of the source the stream belongs to, such as a driver or a file.
- `stream_name` (`str`): name of the stream within its `source_id`. The pair identifies the stream.
- `property_uri` (`str`, optional): URI of the property in the graph that this stream measures. When omitted, Acquirium generates a property for the stream and marks it `is_disconnected`. See [Streams without a property](#streams-without-a-property).
- `value_kind` (`str`, optional): `"numeric"` or `"text"`. When omitted, the stream is numeric; a value that is not a number is still kept as text.
- `label` (`str`, optional): readable name, written on the property. A generated property without a label gets the `stream_name`. Registering again with a `label` replaces the one this source wrote. Registering again without one keeps it.
- `unit`, `quantity_kind`, `medium`, `substance` (`str` or `URIRef`, optional): a URI is used as given. Plain text such as `"L/min"` is matched to a URI, as [`resolve_property_metadata`](metadata.md#acquiriumresolve_property_metadata) does. Text that matches nothing is skipped with a `UserWarning`.
- `data_source` (`str`, optional): a tag written on the property. Queries can filter on it.
- `metadata` (`dict`, optional): more metadata for the property, with the same rules as [`insert_metadata`](metadata.md#acquiriuminsert_metadata). A key that repeats one of the keys above, such as `unit`, must have the same value.
- `properties` (`dict`, optional): extra graph statements for the stream, as a mapping of predicate URI to value.

A stream registered without `property_uri` holds one `unit`, `quantity_kind`, `medium` and `substance`. Registering it again with another value replaces the old one.

When `property_uri` already has metadata in the graph, the values in the call are compared with it:

- A key the property does not have yet is added.
- A `quantity_kind`, `medium`, `substance` or `data_source` that differs from the property's raises `ValueError`, and nothing is written.
- A `unit` that differs is accepted when the two units can be converted into each other. It is then recorded as the unit the stream's values are stored in, and the property keeps its own unit. A unit that cannot be converted raises `ValueError`.

A stream whose unit was corrected with [`correct_unit`](metadata.md#acquiriumcorrect_unit) keeps the corrected unit. A `unit` that differs from it is not written: the call warns with a `UserWarning` and lists the stream in `unit_conflicts`. The stream is registered otherwise, and its readings are accepted as sent. See [Units](../../explanation/units.md#drivers-that-disagree).

**Returns**

A `dict`:

- `changed` (`bool`): whether the graph needed any write.
- `warnings` (`list[str]`): the warnings also emitted as `UserWarning`.
- `unit_conflicts` (`list[dict]`): one entry per stream that keeps a corrected unit, with `source_id`, `stream_name`, `supplied` (the unit URI given) and `retained` (the unit URI kept, or `None` when the unit was cleared).

**Raises**

- `ValueError`: when a stream has no `source_id`, or has neither a `stream_name` nor a `property_uri`.
- `ValueError`: when `value_kind` is not `"numeric"` or `"text"`.
- `ValueError`: when a value conflicts with the property's metadata, as described above.
- `ValueError`: when `metadata` and the stream give different values for the same key.
- `ValueError`: when `property_uri` is omitted and the stream is already connected to several properties.

**Example**

```python
acq.register_streams([
    {"source_id": "lab", "stream_name": "flow",
     "property_uri": "urn:ex:pump-1-flow", "unit": "L/min"},
    {"source_id": "lab", "stream_name": "temp", "unit": "degC",
     "label": "Tank temperature"},
    {"source_id": "lab", "stream_name": "state"},
])
```

A unit that cannot be converted to the property's unit:

```python
acq.register_streams([
    {"source_id": "lab", "stream_name": "flow",
     "property_uri": "urn:ex:pump-1-flow", "unit": "degC"},
])
```

```text
ValueError: unit mismatch for point <urn:ex:pump-1-flow>: the point has <http://qudt.org/vocab/unit/L-PER-MIN>, the stream provided <http://qudt.org/vocab/unit/DEG_C> and they are not convertible
```

### Streams without a property

A stream registered without `property_uri` gets a generated property that is marked `is_disconnected`. The stream can be written and read like any other. A query lists such streams with `is_disconnected=True`:

```python
print(acq.query().measurement().where(is_disconnected=True))
```

```text
Query
  data: measurement, is_disconnected=True
2 matches:
┌─────────────────────────────────────────────────┬──────────────────┐
│ data                                            ┆ data.label       │
│ ---                                             ┆ ---              │
│ str                                             ┆ str              │
╞═════════════════════════════════════════════════╪══════════════════╡
│ acq:956809db-a863-541b-b478-1fed2a810cfa__point ┆ Tank temperature │
│ acq:a3a0305e-b76e-5f59-9b80-2c5794f53af8__point ┆ state            │
└─────────────────────────────────────────────────┴──────────────────┘
```

To connect the stream later, register it again with a `property_uri`:

```python
acq.register_streams([
    {"source_id": "lab", "stream_name": "temp",
     "property_uri": "urn:ex:tank-1-temp"},
])
```

The generated property is removed and its metadata moves to `property_uri`:

- The unit, quantity kind and medium are checked as in any registration with a `property_uri`. A mismatch raises `ValueError` and nothing is written.
- The substance, the data source and the keys given in `metadata` are written where `property_uri` has no value. Where it has a different value, it keeps its own and a warning says so.
- The label moves only when `property_uri` has none.
- A value given in the connecting call wins over the value the generated property had.

In the example, `urn:ex:tank-1-temp` now has the unit `DEG_C` and the label `"Tank temperature"`. Once a stream is connected, registering it again without `property_uri` describes the connected property.

## `Acquirium.read`

Read several streams together when a write could arrive between separate
requests. Suppose a pump reports flow every minute and its operating mode
only when it changes.

```python
flow = acq.stream("pump", "flow")
mode = acq.stream("pump", "mode")
readings = acq.read([flow, mode])
print(readings.columns)
```

```text
['time', 'stream_uri', 'number', 'text']
```

Use `acq.read([flow, mode], shape="wide")` for one row per timestamp.
For example, if only flow reported at 10:01, the result looks like this.

| time (UTC) | flow | mode |
|---|---:|---|
| 10:00 | 1.5 | AUTO |
| 10:01 | 2.5 | null |

Wide reads align exact times without filling gaps. A stream with both
numbers and text gets a separate `_text` column for text. Ambiguous or
reserved names use stream URIs. Repeated handles read the stream once.

Both shapes accept the same inclusive `start` and `end` as `Stream.dataframe`.
`order` and `limit` apply to each stream before alignment. Use `epoch` to
revisit a snapshot, `after` to wait through a write, or `view="raw"` to
read original samples.

## `Acquirium.stream`

```python
Acquirium.stream(source, name)
Acquirium.stream(uri=stream_uri)
```

Returns a [`Stream`](#stream) handle. The call does not contact the server and does not check that the stream exists.

**Parameters**

- `source` (`str`): the `source_id` used to register or write to the stream.
- `name` (`str`): the `stream_name` within that source.
- `uri` (`str` or `URIRef`): use this form when you already have the `stream_uri`.
  A single positional argument also accepts a stream URI.

**Returns**

A [`Stream`](#stream).

**Example**

```python
flow = acq.stream(source="lab", name="flow")
print(flow)
print(acq.stream(uri=flow.stream_uri) == flow)
```

```text
urn:acquirium#9c44aa6f-badd-52bd-9edc-558a98c22c26
True
```

## `Acquirium.reference_uri`

```python
Acquirium.reference_uri(source_id, stream_name)
```

Returns the `stream_uri` of a `source_id` and `stream_name` pair. The URI is computed from the two names, so it is the same on every server and the stream does not have to exist.

**Parameters**

- `source_id` (`str`): name of the source.
- `stream_name` (`str`): name of the stream within the source.

**Returns**

An `rdflib.URIRef`.

**Example**

```python
acq.reference_uri("lab", "flow")
```

```text
rdflib.term.URIRef('urn:acquirium#9c44aa6f-badd-52bd-9edc-558a98c22c26')
```

## `Acquirium.preview_stream_deletion`

```python
Acquirium.preview_stream_deletion(stream=None, *, source_id=None, stream_name=None)
```

Returns what deleting a stream would do, and changes nothing.
Name the stream with `source_id` and `stream_name`, or with `stream`: its `stream_uri`, a point URI linked to it alone, or a `stream_name` only one source has.
A name several sources have raises `HTTPError` listing them.

**Returns**

A `dict` with `stream`, `readings`, `graph`, `canonical`, `transforms`, `drivers`, `notice` and `expect`; the fields are described under [`POST /streams/delete/preview`](../server/http-api.md#post-streamsdeletepreview).
`acquirium.views.deletion_preview(preview)` formats it as `acquirium stream delete` prints it.

## `Acquirium.delete_stream`

```python
Acquirium.delete_stream(stream=None, *, source_id=None, stream_name=None, request_id=None, expect=None)
```

Deletes a source stream: its registration, its links, its generated property when nothing else uses it, and its current readings.
Stop collecting this channel first. A running producer can register it again after deletion.
See [Deleting a stream](../../explanation/stream-lifecycle.md#deleting-a-stream).

**Parameters**

- `stream`, `source_id`, `stream_name`: the stream, as for the preview.
- `request_id` (`str`): makes a resend return the same record. Generated when omitted.
- `expect` (`dict`): the preview's `expect`. When the graph or the transform plan changed since the preview, the call raises `DeletionPreviewStale`, whose `preview` is the new one; when the name belongs to another stream, `StreamIdentityChanged`.

**Returns**

The deletion record, with `status` `"deleted"`.
A step that fails raises `StreamDeletionFailed`, whose `record` has the `error`; calling `delete_stream` again resumes it.

**Example**

The `state` stream registered above was never written, and its generated property goes with it:

```python
preview = acq.preview_stream_deletion(source_id="lab", stream_name="state")
print(preview["readings"]["row_count"], [p["removed"] for p in preview["graph"]["points"]])
record = acq.delete_stream(source_id="lab", stream_name="state", expect=preview["expect"])
record["status"]
```

```text
0 [True]
'deleted'
```

A transform output is refused with `ValueError`, naming the transform.
For a configured actor output, remove the port and successfully reload
first. Stopping the process leaves its ownership in force. See
[interrupted deletions](../../explanation/stream-lifecycle.md#interrupted-deletions).

## `Acquirium.deleted_streams`

```python
Acquirium.deleted_streams(source_id=None)
```

Returns the deletion records of streams being deleted (`deleting`), whose deletion failed (`failed`), or deleted (`deleted`), newest first. A completed request can refer to a name now in use again.

## `Stream`

`aq.Stream.from_source(source, name)` builds an unbound handle for use in
a declaration file, for example `aq.Stream.from_source("plant", "flow")`.
Use `acq.stream("plant", "flow")` for a handle connected to the server
when you want to read data or edit metadata.

```python
acquirium.Stream(stream_uri)
```

A handle for one stream. It holds no data: each read asks the server for the current values. Get one from [`Acquirium.stream`](#acquiriumstream). A `Stream` built directly is not bound to a client and cannot read.

Two handles are equal when their `stream_uri` is equal. `str(stream)` returns the `stream_uri`.

For a declaration that names its streams before the server starts, use
`Stream.from_source(source, name)` to make an unbound handle from the
registered source and stream names.

```python
import acquirium as aq

flow = aq.Stream.from_source("lab", "flow")
```

**Attributes**

- `stream_uri` (`str`): the URI of the stream.

## `Stream.between`

```python
Stream.between(start, end)
```

Selects the values from `start` to `end`. Both ends are included.

**Parameters**

- `start` (`datetime` or `str`): first time of the range. A string is read as an ISO 8601 timestamp. A value without a time zone is taken as UTC.
- `end` (`datetime` or `str`): last time of the range, with the same rules.

**Returns**

A [`StreamInterval`](#streaminterval).

**Raises**

- `ValueError`: when `end` is before `start`.

**Example**

```python
interval = flow.between("2026-01-01T01:00", "2026-01-01T02:00")
print(repr(interval))
```

```text
<StreamInterval urn:acquirium#9c44aa6f-badd-52bd-9edc-558a98c22c26 [2026-01-01T01:00:00+00:00, 2026-01-01T02:00:00+00:00]>
```

## `Stream.dataframe`

```python
Stream.dataframe(*, start=None, end=None, **options)
```

Reads the values of the stream. Here and in `acq.read`, an inclusive end
includes the entire named microsecond. Supply seven to nine fractional
digits to select through an exact nanosecond, even when the last digits
are zero.

**Parameters**

- `start` (`datetime` or `str`, optional): only values at or after this time. A value without a time zone is taken as UTC.
- `end` (`datetime` or `str`, optional): only values at or before this time.
- `limit` (`int`, optional): largest number of rows to return.
- `order` (`str`, default `"asc"`): `"asc"` for oldest first, `"desc"` for newest first.
- `timeout` (`float`, default `60.0`): seconds to wait for the server.
- `after`: wait for live evaluation through a write result, receipt, collection of writes or saved sequence number.
- `epoch` (`int`, optional): read at a published epoch. See [historical stream metadata](../../explanation/escapement-core.md#historical-stream-metadata) for epochs from before catalog history.
- `view` (`str`, default `"canonical"`): `"canonical"` reads the last replacement and `"raw"` the original input.
- `value_mode` (`str`, default `"default"`): which values are returned.
  - `"default"`: only values of the stream's effective kind at the selected epoch.
  - `"numeric"`: only the numeric values.
  - `"text"`: only the text values.
  - `"coalesce"`: every value, as text.
  - `"typed"`: readings at one epoch with UTC nanosecond `time`, nullable Float64 `number` and nullable String `text`. Each row sets one value column.

**Returns**

In other modes, a Polars `DataFrame` with the columns `time` (UTC) and `value`. `value` is `f64` for a numeric stream and `str` for a text stream. A stream with no values, or one that does not exist, gives an empty frame.

**Raises**

- `RuntimeError`: when the handle is not bound to a client.
- `requests.exceptions.HTTPError`: when the server rejects the request, for example an `order` other than `"asc"` or `"desc"`.

**Example**

```python
acq.insert_timeseries("lab", "flow", [
    ("2026-01-01T00:00:00Z", 1.5),
    ("2026-01-01T01:00:00Z", 2.5),
    ("2026-01-01T02:00:00Z", 3.5),
])
print(flow.dataframe())
print(flow.dataframe(limit=1, order="desc"))
```

```text
shape: (3, 2)
┌─────────────────────────┬───────┐
│ time                    ┆ value │
│ ---                     ┆ ---   │
│ datetime[ns, UTC]       ┆ f64   │
╞═════════════════════════╪═══════╡
│ 2026-01-01 00:00:00 UTC ┆ 1.5   │
│ 2026-01-01 01:00:00 UTC ┆ 2.5   │
│ 2026-01-01 02:00:00 UTC ┆ 3.5   │
└─────────────────────────┴───────┘
shape: (1, 2)
┌─────────────────────────┬───────┐
│ time                    ┆ value │
│ ---                     ┆ ---   │
│ datetime[ns, UTC]       ┆ f64   │
╞═════════════════════════╪═══════╡
│ 2026-01-01 02:00:00 UTC ┆ 3.5   │
└─────────────────────────┴───────┘
```

## `Stream.insert_metadata`

```python
Stream.insert_metadata(values, *, relabel=False)
```

Attaches metadata to the stream. It is written on the property of the stream, with the rules of [`Acquirium.insert_metadata`](metadata.md#acquiriuminsert_metadata). `acq.insert_metadata(stream, values)` does the same.

`unit` is the exception: it corrects the unit of this stream alone, as [`Acquirium.correct_unit`](metadata.md#acquiriumcorrect_unit) does, and other streams on the same property keep theirs.

**Parameters**

- `values` (`dict`): the keys and values to write.
- `relabel` (`bool`, default `False`): allow a `unit` correction of a stream that has stored readings. It applies to this call only.

**Returns**

A `dict`, as [`Acquirium.insert_metadata`](metadata.md#acquiriuminsert_metadata) returns.

**Raises**

- `ValueError`: when the stream is not registered, or when it is connected to several properties. In the second case pass the URI of one property to `Acquirium.insert_metadata`.
- `UnitRelabelRequired`: when `unit` changes the unit of a stream with stored readings and `relabel` is not `True`. Nothing is written.

**Example**

```python
acq.stream("lab-import", "effluent-ph").insert_metadata({"sampled_by": "day shift"})
```

```text
{'ok': True, 'message': 'update applied', 'changed': True, 'nodes': 1}
```

## `StreamInterval`

```python
acquirium.StreamInterval(stream, start, end)
```

A stream between two times. Get one from [`Stream.between`](#streambetween). It holds no data: a read returns the values present at the time of the read.

**Attributes**

- `stream` ([`Stream`](#stream)): the stream.
- `start` (`datetime`): first time of the range, in UTC.
- `end` (`datetime`): last time of the range, in UTC.
- `stream_uri` (`str`): the URI of the stream.

**Raises**

- `ValueError`: when `end` is before `start`.

## `StreamInterval.dataframe`

```python
StreamInterval.dataframe(**options)
```

Reads the values in the interval. Both ends are included.

**Parameters**

- `limit`, `order`, `timeout`, `value_mode`: as in [`Stream.dataframe`](#streamdataframe).

**Returns**

A Polars `DataFrame` with the columns `time` and `value`.

**Example**

```python
print(flow.between("2026-01-01T01:00", "2026-01-01T02:00").dataframe())
```

```text
shape: (2, 2)
┌─────────────────────────┬───────┐
│ time                    ┆ value │
│ ---                     ┆ ---   │
│ datetime[ns, UTC]       ┆ f64   │
╞═════════════════════════╪═══════╡
│ 2026-01-01 01:00:00 UTC ┆ 2.5   │
│ 2026-01-01 02:00:00 UTC ┆ 3.5   │
└─────────────────────────┴───────┘
```

## Freshness and history

`stream.latest_timestamp(view="canonical")` returns the latest stored event as
a UTC datetime. `stream.age(view="canonical")` returns a signed timedelta.
Both give None for an empty stream. Select `view="raw"` for sources.
`acq.freshness(streams, view="canonical")` accepts handles or URI strings and
returns a URI-keyed mapping with `latest`, `age` and common `observed_at`.
Datetimes have microsecond precision.

`stream.history(*, start=None, end=None, after=None, limit=1000, epoch=None)`
reads physical versions at one epoch. Event-time bounds are half-open and
accept UTC nanoseconds, datetimes or ISO text. `after` selects versions
beginning or ending after that epoch. Check `retention` and `truncated`.
The first 1–10,000 rows are ordered by `time_ns` then `since`. An open
`until` means current at that snapshot. A retired stream requires an earlier
readable epoch. Limit the event-time range for large archives because the
engine may materialize the selected stream before the response limit.

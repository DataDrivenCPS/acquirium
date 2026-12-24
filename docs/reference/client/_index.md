---
title: Client
---

The client is the Python object that talks to an Acquirium server. `acquirium.init()` returns one, and every other call on these pages is a method of it. The examples use `acq` for the client.

```python
import acquirium as aq

acq = aq.init()
```

| Page | Covers |
|---|---|
| [Starting and stopping](starting.md) | `init`, `shutdown`, the `Acquirium` class and its attributes |
| [Streams](streams.md) | Registering streams, and the `Stream` and `StreamInterval` handles that read them |
| [Time series](timeseries.md) | Inserting values into streams |
| [Graph](graph.md) | Inserting RDF, SPARQL updates, validation and the graph version |
| [Metadata](metadata.md) | Attaching metadata to nodes and matching text to URIs |
| [Querying](querying.md) | The methods that start a query |
| [Logs](logs.md) | Plant log entries |
| [Transforms](transforms.md) | Trying, deploying and inspecting transforms |

The query builder returned by `acq.query()` is described in the [query reference](../query/_index.md). Transforms are described in the [transform reference](../transforms/_index.md) and experiments in the [experiment reference](../experiments/_index.md).

## All items

| Item | Kind | Purpose |
|---|---|---|
| [`acquirium.init`](starting.md#acquiriuminit) | function | Return a client, starting a local server when needed |
| [`acquirium.shutdown`](starting.md#acquiriumshutdown) | function | Disconnect, and stop the server this process started |
| [`Acquirium`](starting.md#acquirium) | class | Connect to a server that is already running |
| [`Acquirium.address`](starting.md#acquiriumaddress) | property | Address of the server |
| [`Acquirium.client`](starting.md#other-attributes) | attribute | The lower-level HTTP client |
| [`Acquirium.study`](starting.md#other-attributes) | attribute | Entry point for experiments |
| [`Acquirium.insert_batch_rows`](starting.md#other-attributes) | attribute | Largest number of rows sent in one insert request |
| [`Acquirium.register_streams`](streams.md#acquiriumregister_streams) | method | Register streams and their metadata |
| [`Acquirium.stream`](streams.md#acquiriumstream) | method | Return a handle for one stream |
| [`Acquirium.reference_uri`](streams.md#acquiriumreference_uri) | method | The `stream_uri` of a `source_id` and `stream_name` pair |
| [`Acquirium.preview_stream_deletion`](streams.md#acquiriumpreview_stream_deletion) | method | Check which registrations, readings and calculations would be affected |
| [`Acquirium.delete_stream`](streams.md#acquiriumdelete_stream) | method | Retire a source and suspend future writes |
| [`Acquirium.deleted_streams`](streams.md#acquiriumdeleted_streams) | method | List held streams and deletion progress |
| [`Acquirium.undelete_stream`](streams.md#acquiriumundelete_stream) | method | Permit new data under the same name |
| [`Stream.from_source`](streams.md#stream) | class method | Identify an input without connecting |
| [`Stream.insert_metadata`](streams.md#streaminsert_metadata) | method | Set metadata using a bound handle |
| [`Stream`](streams.md#stream) | class | Handle for one stream |
| [`Stream.between`](streams.md#streambetween) | method | Select a time range of a stream |
| [`Stream.dataframe`](streams.md#streamdataframe) | method | Read the values of a stream |
| [`StreamInterval`](streams.md#streaminterval) | class | A stream between two times |
| [`StreamInterval.dataframe`](streams.md#streamintervaldataframe) | method | Read the values in the interval |
| [`Acquirium.insert_timeseries`](timeseries.md#acquiriuminsert_timeseries) | method | Insert values into one stream |
| [`Acquirium.insert_timeseries_batch`](timeseries.md#acquiriuminsert_timeseries_batch) | method | Insert values into several streams |
| [`Acquirium.insert_timeseries_arrow`](timeseries.md#acquiriuminsert_timeseries_arrow) | method | Insert an Arrow table of values |
| [`Acquirium.delete_timeseries`](timeseries.md#acquiriumdelete_timeseries) | method | Delete individual timestamps |
| [`Acquirium.correct_unit`](metadata.md#acquiriumcorrect_unit) | method | Correct the interpretation of stored numbers |
| [`Acquirium.resolve_point_metadata`](metadata.md#acquiriumresolve_property_metadata) | method | Alias of `resolve_property_metadata` |
| [`Acquirium.insert_graph`](graph.md#acquiriuminsert_graph) | method | Insert RDF text |
| [`Acquirium.insert_graph_file`](graph.md#acquiriuminsert_graph_file) | method | Insert an RDF file |
| [`Acquirium.sparql_update`](graph.md#acquiriumsparql_update) | method | Run a SPARQL update |
| [`Acquirium.validate_graph`](graph.md#acquiriumvalidate_graph) | method | Check the graph against the ontology shapes |
| [`Acquirium.graph_version`](graph.md#acquiriumgraph_version) | method | Version number of the graph |
| [`Acquirium.graph_status`](graph.md#acquiriumgraph_status) | method | Version numbers and rebuild state of the graph |
| [`Acquirium.insert_metadata`](metadata.md#acquiriuminsert_metadata) | method | Attach metadata to one node |
| [`Acquirium.attr`](metadata.md#acquiriumattr) | property | Attribute names for `Query.where` |
| [`Acquirium.resolve_property_metadata`](metadata.md#acquiriumresolve_property_metadata) | method | Match the metadata text of one property to URIs |
| [`Acquirium.resolve`](metadata.md#acquiriumresolve) | method | Match one text to a URI |
| [`Acquirium.point`](metadata.md#acquiriumpoint) | method | Wrap a property URI for an experiment variable |
| [`Acquirium.query`](querying.md#acquiriumquery) | method | Start an empty query |
| [`Acquirium.explore`](querying.md#acquiriumexplore) | method | Same as `query` |
| [`Acquirium.find_all_data`](querying.md#acquiriumfind_all_data) | method | Start a query over every property that has a stream |
| [`Acquirium.insert_log`](logs.md#acquiriuminsert_log) | method | Add a plant log entry |
| [`Acquirium.read_logs`](logs.md#acquiriumread_logs) | method | Read plant log entries |
| [`Acquirium.delete_logs`](logs.md#acquiriumdelete_logs) | method | Delete all plant log entries |
| [`Acquirium.scopes`](transforms.md#scopes) | method | List scopes for a proposed instance or installed name |
| [`Acquirium.simulate`](transforms.md#simulate) | method | Run a local calculation on stored readings and optionally compare |
| [`Acquirium.status`](transforms.md) | method | Sample progress, issues and unavailable sections |
| [`Acquirium.drivers`](transforms.md) | property | Read driver activity handles by name |
| [`Acquirium.freshness`](streams.md#freshness-and-history) | method | Read selected event times and ages together |
| [`Stream.latest_timestamp`](streams.md#freshness-and-history) | method | Latest event time |
| [`Stream.age`](streams.md#freshness-and-history) | method | Signed time since the latest reading |
| [`Stream.history`](streams.md#freshness-and-history) | method | Retained versions of physical readings |
| [`Deployment.status`, `Deployment.wait`](transforms.md#observation-handles) | methods | Check the installed change through its fixed input epoch |
| [`TransformHandle`](transforms.md#observation-handles) | handle | Read status, instances, activity and history or wait |
| [`Instance.status`, `Instance.outputs`](transforms.md#observation-handles) | method and attribute | Inspect one scope and read its output streams |
| [`DriverHandle.status`](transforms.md#observation-handles) | method | Read a new activity observation |
| [`Acquirium.reload`](transforms.md) | method | Install the configured transforms and actors |
| [`Acquirium.preview`](transforms.md) | method | Report what installing transform instances would do |
| [`Acquirium.list_transforms`](transforms.md) | method | List installed transforms |
| [`Acquirium.inspect_transform`](transforms.md) | method | Details of one installed transform |
| [`Acquirium.wait`](transforms.md#wait-for-a-write) | method | Wait for evaluation of a receipt |
| [`Acquirium.engine_snapshot`](transforms.md#wait-for-a-write) | method | Inspect a published epoch, plan and failures |
| [`Acquirium.engine_status`](transforms.md#wait-for-a-write) | method | Check progress and capacity |
| [`Acquirium.retry_engine`](transforms.md#recover-a-calculation) | method | Retry failed calculations after fixing the cause |
| [`Acquirium.pause`](transforms.md#recover-a-calculation) | method | Stop evaluation across all scopes |
| [`Acquirium.resume`](transforms.md#recover-a-calculation) | method | Resume and catch up |
| [`Acquirium.preview_recompute`](transforms.md#recover-a-calculation) | method | Estimate a historical rerun |
| [`Acquirium.recompute`](transforms.md#recover-a-calculation) | method | Submit a rerun and return a handle |
| [`Acquirium.recomputation`](transforms.md#recover-a-calculation) | method | Reconnect to an existing rerun by ID |

---
title: Time series
---

These methods insert values into streams. A stream must be registered with [`register_streams`](streams.md#acquiriumregister_streams) before values are inserted into it. To read values back, use [`Stream.dataframe`](streams.md#streamdataframe) for one stream or a [query](../query/_index.md) for several.

| Item | Purpose |
|---|---|
| [`Acquirium.insert_timeseries`](#acquiriuminsert_timeseries) | Insert values into one stream |
| [`Acquirium.insert_timeseries_batch`](#acquiriuminsert_timeseries_batch) | Insert values into several streams |
| [`Acquirium.insert_timeseries_arrow`](#acquiriuminsert_timeseries_arrow) | Insert an Arrow table of values |

The three methods share these rules:

- A stream holds one value per timestamp. Inserting a value at a timestamp that already has one overwrites it, so sending the same rows twice is safe.
- A timestamp without a time zone is taken as UTC.
- A value is a number, a string or `None`. Numeric streams parse numeric strings and keep other text for `value_mode="typed"` or `"text"`. Text streams store numbers as text. Missing values are skipped.
- A stream registered without a `value_kind` becomes numeric when it receives its first number.

## Publication and evaluation

Inserts return a `WriteResult` with `rows_inserted`, `published` and one
`Receipt` per request in `receipts`. Dictionary access still works.
The default wait allows 30 seconds for source publication. Use `wait=0`
to return after durable admission.

```python
result = acq.insert_timeseries_batch(source_id, streams, wait=0)
snapshot = acq.wait(result)
```

Pass one receipt, a result, or several writes from the same server.
`acq.wait(result.receipts[0])` waits through the first request.
`acq.wait([first, second])` waits through both writes in one call.
An empty collection returns the current snapshot. The publication flags
describe the original replies and do not refresh when you wait.

A wait covers live evaluation. Use `built=True` to include eligible historical
builds. Check `snapshot["failures"]` for outstanding work. Compare source
readings at `evaluated` with derived readings at `epoch` from the same snapshot.
A read with `after=result`, `after=receipt` or `after=[first, second]` also waits for live evaluation, then
selects the latest snapshot unless you specify a valid epoch.

A timeout leaves accepted requests in progress. To retry after a lost
response, reuse the same `request_id` and payload.

The examples on this page use the streams registered on the [Streams](streams.md) page and these two timestamps:

```python
from datetime import datetime, timezone

t0 = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
t1 = datetime(2026, 1, 1, 1, 0, tzinfo=timezone.utc)
```

## `Acquirium.insert_timeseries`

```python
Acquirium.insert_timeseries(source_id, stream_name, rows, *, request_id=None, wait=30,
                            replace=False)
```

Inserts values into one stream.

**Parameters**

- `source_id` (`str`): name of the source the stream belongs to.
- `stream_name` (`str`): name of the stream within the source.
- `rows` (`list` of `(datetime, value)` tuples): the values to insert. The timestamp can also be an ISO 8601 string.
- `replace` (`bool`, default `False`): when `True`, the stream holds exactly `rows` afterwards. Values at other timestamps are removed, and an empty `rows` clears the stream.

**Returns**

A `dict` with the number of rows written:

```python
{'ok': True, 'rows_inserted': 3}
```

**Raises**

- `requests.exceptions.HTTPError`: when the stream is not registered.
- `requests.exceptions.InvalidJSONError`: when a value is `nan` or infinite. Use `None` for a missing value.

**Example**

```python
flow = acq.stream("lab", "flow")
print(acq.insert_timeseries("lab", "flow", [(t0, 1.5), (t1, 2.5)]))
print(acq.insert_timeseries("lab", "flow", [(t0, 9.0)], replace=True))
print(flow.dataframe())
```

```text
{'ok': True, 'rows_inserted': 2}
{'ok': True, 'rows_inserted': 1}
shape: (1, 2)
┌─────────────────────────┬───────┐
│ time                    ┆ value │
│ ---                     ┆ ---   │
│ datetime[μs, UTC]       ┆ f64   │
╞═════════════════════════╪═══════╡
│ 2026-01-01 00:00:00 UTC ┆ 9.0   │
└─────────────────────────┴───────┘
```

A stream that was not registered:

```python
acq.insert_timeseries("lab", "pressure", [(t0, 1.5)])
```

```text
requests.exceptions.HTTPError: 400 Client Error: Bad Request for url: http://127.0.0.1:50737/insert_timeseries; response body: stream urn:acquirium#... is not registered
```

## `Acquirium.insert_timeseries_batch`

```python
Acquirium.insert_timeseries_batch(source_id, streams, *, request_id=None, wait=30, replace=())
```

Inserts values into several streams of one source. Large inputs are split into several requests of at most `insert_batch_rows` rows each (10,000, the server's limit, unless the client was created with a smaller value).

**Parameters**

- `source_id` (`str`): name of the source the streams belong to.
- `streams` (`dict`): maps each `stream_name` to a list of `(datetime, value)` tuples.

**Returns**

A `dict` with the number of rows written and the number of requests sent:

```python
{'ok': True, 'rows_inserted': 5, 'batches': 1}
```

**Raises**

- `requests.exceptions.HTTPError`: when one of the streams is not registered. Note that requests sent before the failing one are already stored.
- `requests.exceptions.InvalidJSONError`: when a value is `nan` or infinite.

**Example**

```python
print(acq.insert_timeseries_batch("lab", {
    "flow": [(t0, 1.0), (t1, 2.0)],
    "temp": [(t0, 20.5)],
    "state": [(t0, "on"), (t1, "off")],
}))
print(acq.stream("lab", "state").dataframe())
```

```text
{'ok': True, 'rows_inserted': 5, 'batches': 1}
shape: (2, 2)
┌─────────────────────────┬───────┐
│ time                    ┆ value │
│ ---                     ┆ ---   │
│ datetime[μs, UTC]       ┆ str   │
╞═════════════════════════╪═══════╡
│ 2026-01-01 00:00:00 UTC ┆ on    │
│ 2026-01-01 01:00:00 UTC ┆ off   │
└─────────────────────────┴───────┘
```

## `Acquirium.insert_timeseries_arrow`

```python
Acquirium.insert_timeseries_arrow(source_id, table, *, request_id=None, wait=30)
```

Inserts a PyArrow table that holds values of one or more streams of one source. Tables are split into atomic requests of at most 10,000 rows.

**Parameters**

- `source_id` (`str`): name of the source the streams belong to.
- `table` (`pyarrow.Table`): a table with three columns:
  - `ts`: the timestamp.
  - `stream_name`: the name of the stream the row belongs to.
  - `value`: the value. The column has one type, so numbers and strings go in separate tables.

**Returns**

A `dict` with the number of rows written:

```python
{'ok': True, 'rows_inserted': 2}
```

**Raises**

- `requests.exceptions.HTTPError`: when a stream is not registered or a column is missing. The message does not include the reason.

**Example**

```python
import pyarrow as pa

table = pa.table({
    "ts": pa.array([datetime(2026, 1, 1, 2, 0, tzinfo=timezone.utc)] * 2,
                   type=pa.timestamp("us", tz="UTC")),
    "stream_name": ["flow", "temp"],
    "value": [3.0, 21.0],
})
print(acq.insert_timeseries_arrow("lab", table))
print(flow.dataframe())
```

```text
{'ok': True, 'rows_inserted': 2}
shape: (3, 2)
┌─────────────────────────┬───────┐
│ time                    ┆ value │
│ ---                     ┆ ---   │
│ datetime[μs, UTC]       ┆ f64   │
╞═════════════════════════╪═══════╡
│ 2026-01-01 00:00:00 UTC ┆ 1.0   │
│ 2026-01-01 01:00:00 UTC ┆ 2.0   │
│ 2026-01-01 02:00:00 UTC ┆ 3.0   │
└─────────────────────────┴───────┘
```

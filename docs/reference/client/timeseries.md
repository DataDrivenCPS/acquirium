---
title: Time series
---

These methods write or remove individual observations. A stream must be registered with [`register_streams`](streams.md#acquiriumregister_streams) before values are inserted into it. To read values back, use [`Stream.dataframe`](streams.md#streamdataframe) for one stream, [`acq.read`](streams.md#acquiriumread) for several handles, or a [query](../query/_index.md) to find streams by metadata.

| Item | Purpose |
|---|---|
| [`Acquirium.insert_timeseries`](#acquiriuminsert_timeseries) | Insert values into one stream |
| [`Acquirium.insert_timeseries_batch`](#acquiriuminsert_timeseries_batch) | Insert values into several streams |
| [`Acquirium.insert_timeseries_arrow`](#acquiriuminsert_timeseries_arrow) | Insert an Arrow table of values |
| [`Acquirium.delete_timeseries`](#acquiriumdelete_timeseries) | Remove selected timestamps |

The three insert methods share these rules.

- A stream holds one value per timestamp. Inserting a value at a timestamp that already has one overwrites it, so sending the same rows twice is safe.
- A timestamp is a `datetime`, an integer of UTC nanoseconds, or an ISO 8601 date such as `2026-01-01`, optionally followed by `T` or a space and a time to minutes, seconds, or up to nine fractional digits, and optionally an offset such as `Z`, `+02:00` or `-0530`. Other text, such as `2026/01/01`, is rejected before any request is sent.
- A timestamp without a time zone is taken as UTC.
- A value is a number, a string or `None`. Numeric-looking strings become numbers in a numeric stream. Other text is preserved and available through `value_mode="typed"`, `"text"` or `"coalesce"`. A text stream stores numbers as text.
- A stream registered without a `value_kind` is numeric. Booleans count as numbers and travel as `1.0` or `0.0` on numeric streams, and as `"True"` or `"False"` on text streams.
- Inserts return a `WriteResult` with `result.rows_inserted`, `result.published` and one `Receipt` per request in `result.receipts`. Dictionary access still works. By default the client waits up to 30 seconds for publication. Pass `wait=0` for durable acceptance, then call `acq.wait(result)` to wait through live evaluation.
- Pass a stable `request_id` to retry the same payload. Escapement deduplicates requests within its retry window. The client retries requests refused with HTTP 503 for up to `retry_for` seconds (60 by default).

To read a calculated stream after writing its input, pass the result
directly to `output.dataframe(after=result)`. This waits for live evaluation.
A pending write (`result.published == False`) may still publish after
the server's `wait` budget expires. The HTTP `timeout` limits how long the
client waits for a response on each attempt.

See [Wait for a write](transforms.md#wait-for-a-write) before comparing derived and source data.

The examples on this page use the streams registered on the [Streams](streams.md) page and these two timestamps:

```python
t0 = "2026-01-01T00:00:00Z"
t1 = "2026-01-01T01:00:00Z"
```

## `Acquirium.insert_timeseries`

```python
Acquirium.insert_timeseries(source_id, stream_name, rows, *, replace=False,
                            request_id=None, wait=30, timeout=60, retry_for=60)
```

Inserts values into one stream.

**Parameters**

- `source_id` (`str`): name of the source the stream belongs to.
- `stream_name` (`str`): name of the stream within the source.
- `rows` (`list` of `(timestamp, value)` tuples): the values to insert. Use an ISO 8601 string, a `datetime`, or UTC nanoseconds.
- `replace` (`bool`, default `False`): when `True`, the stream holds exactly `rows` afterwards. Values at other timestamps are removed, and an empty `rows` clears the stream.

**Returns**

A `WriteResult` with keys `ok`, `rows_inserted`, and `receipts`.

**Raises**

- `requests.exceptions.HTTPError`: when the stream is not registered.
- `requests.exceptions.InvalidJSONError`: when a value is `nan` or infinite. Use `None` for a missing value.

**Example**

```python
flow = acq.stream("lab", "flow")
print(acq.insert_timeseries("lab", "flow", [(t0, 1.5), (t1, 2.5)]).rows_inserted)
print(acq.insert_timeseries("lab", "flow", [(t0, 9.0)], replace=True).rows_inserted)
print(flow.dataframe())
```

```text
2
1
shape: (1, 2)
┌─────────────────────────┬───────┐
│ time                    ┆ value │
│ ---                     ┆ ---   │
│ datetime[ns, UTC]       ┆ f64   │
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
Acquirium.insert_timeseries_batch(source_id, streams, *, request_id=None,
                                  replace=(), wait=30, timeout=60, retry_for=60)
```

Inserts values into several streams of one source. Acquirium splits large inputs automatically into requests of at most 10,000 rows.

**Parameters**

- `source_id` (`str`): name of the source the streams belong to.
- `streams` (`dict`): maps each `stream_name` to a list of `(timestamp, value)` tuples.

**Returns**

A `WriteResult` with keys `ok`, `rows_inserted`, `receipts`, and the number of requests in `batches`.

**Raises**

- `requests.exceptions.HTTPError`: when one of the streams is not registered. Note that requests sent before the failing one are already stored.
- `requests.exceptions.InvalidJSONError`: when a value is `nan` or infinite.

**Example**

```python
print(acq.insert_timeseries_batch("lab", {
    "flow": [(t0, 1.0), (t1, 2.0)],
    "temp": [(t0, 20.5)],
    "state": [(t0, "on"), (t1, "off")],
}).rows_inserted)
print(acq.stream("lab", "state").dataframe())
```

```text
5
shape: (2, 2)
┌─────────────────────────┬───────┐
│ time                    ┆ value │
│ ---                     ┆ ---   │
│ datetime[ns, UTC]       ┆ str   │
╞═════════════════════════╪═══════╡
│ 2026-01-01 00:00:00 UTC ┆ on    │
│ 2026-01-01 01:00:00 UTC ┆ off   │
└─────────────────────────┴───────┘
```

## `Acquirium.insert_timeseries_arrow`

```python
Acquirium.insert_timeseries_arrow(source_id, table, *, request_id=None,
                                  wait=30, timeout=60, retry_for=60)
```

Inserts a PyArrow table that holds values of one or more streams of one source. The table is sent using Arrow IPC. Tables of 260,000 rows or more are split into requests of at least 130,000 rows.

**Parameters**

- `source_id` (`str`): name of the source the streams belong to.
- `table` (`pyarrow.Table`): a table with three columns:
  - `ts`: the timestamp.
  - `stream_name`: the name of the stream the row belongs to.
  - `value`: the value. The column has one type, so numbers and strings go in separate tables.
- `request_id` (`str`, optional): a retry identity for the input. Each chunk receives its own derived identity.

**Returns**

A `WriteResult` with keys `ok`, `rows_inserted`, and `receipts`.

**Raises**

- `requests.exceptions.HTTPError`: when a stream is not registered or a column is missing.

**Example**

```python
import pyarrow as pa

table = pa.table({
    "ts": pa.array(["2026-01-01T02:00:00Z"] * 2).cast(pa.timestamp("us", tz="UTC")),
    "stream_name": ["flow", "temp"],
    "value": [3.0, 21.0],
})
print(acq.insert_timeseries_arrow("lab", table).rows_inserted)
print(flow.dataframe())
```

```text
2
shape: (3, 2)
┌─────────────────────────┬───────┐
│ time                    ┆ value │
│ ---                     ┆ ---   │
│ datetime[ns, UTC]       ┆ f64   │
╞═════════════════════════╪═══════╡
│ 2026-01-01 00:00:00 UTC ┆ 1.0   │
│ 2026-01-01 01:00:00 UTC ┆ 2.0   │
│ 2026-01-01 02:00:00 UTC ┆ 3.0   │
└─────────────────────────┴───────┘
```

## `Acquirium.delete_timeseries`

```python
Acquirium.delete_timeseries(source_id, stream_name, timestamps, *,
                            request_id=None, wait=30, timeout=60, retry_for=60)
```

Pass a sequence of exact timestamps using the same UTC rules as for inserts.
The source remains registered and writable. Calculations that depended on a
deleted observation can change or lose their last input.

The result is a single `Receipt`. Check `receipt.published` for source
visibility and `receipt.error` for a publication problem. Pass the receipt itself
to `acq.wait` to wait for evaluation. Use the same request ID and payload
when retrying an uncertain response within the retry window.

```python
receipt = acq.delete_timeseries("lab", "temperature", ["2026-01-01T12:00:00Z"])
status = acq.wait(receipt)
```

See [Correct one reading](../../how-to/correct-a-reading.md) for a complete
example. To retire the source, use [stream deletion](streams.md#acquiriumdelete_stream).

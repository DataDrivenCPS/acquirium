---
title: 2 - Querying Data
---

Use the dissolved solids (TDS) and pH streams from
[1 - Inserting Data](inserting-data.md). When you know the stream names,
read them together with `acq.read()`. Use [a query](#building-a-query)
to find streams by their metadata.

This page is also available as a [Python script](https://github.com/DataDrivenCPS/acquirium/blob/main/examples/documentation/2_querying_data.py) and a [Jupyter notebook](https://github.com/DataDrivenCPS/acquirium/blob/main/examples/documentation/2_querying_data.ipynb).

## Read two streams at one snapshot

The lab recorded TDS three times and pH once. The default long table
keeps one row per reading, with separate columns for numbers and text.

```python
tds = acq.stream("lab-import", "effluent-tds")
ph = acq.stream("lab-import", "effluent-ph")
readings = acq.read([tds, ph])
print(readings.columns)
print(readings.height)
```

```text
['time', 'stream_uri', 'number', 'text']
4
```

Switch to a wide table to see which measurements were taken together.

```python
print(acq.read([tds, ph], shape="wide"))
```

| Time on August 8, 2026 (UTC) | effluent-tds | effluent-ph |
| --- | ---: | ---: |
| 10:00 | 412.0 | null |
| 10:05 | 415.3 | null |
| 10:10 | 418.1 | 7.2 |

Only the 10:10 readings share an exact timestamp. The two earlier pH
cells stay null. See [grouped reads](../reference/client/streams.md#acquiriumread)
for mixed values and duplicate stream names.

## Building a query

In an unfamiliar plant, [explore the model](../how-to/explore-a-model.md) to find equipment and measurement types.
It starts with `acq.query()`, and `measurement()` selects streams.
Printing a query shows a summary of it and the first five streams it selects:

```python
q = acq.query().measurement()     # every registered stream
print(q)
```
```text
Query
  data: measurement
2 matches:
┌─────────────────────────────────┬──────────────┐
│ data                            ┆ data.label   │
│ ---                             ┆ ---          │
│ str                             ┆ str          │
╞═════════════════════════════════╪══════════════╡
│ acq:b67d0b22-3ac0-5060-9618-d9… ┆ effluent-tds │
│ acq:56d39005-89a9-50a3-9b51-f2… ┆ effluent-ph  │
└─────────────────────────────────┴──────────────┘
```

## Reading the data

Query results from `q.dataframe()` default to **wide** format.
In this format, there's one column per stream, and the rows are aligned on `time`.
A stream with no reading at a timestamp has `null` there.
Column names are `data__<label>`.
The label is the `stream_name` unless a `label` was explicitly given at registration.

```python
q.dataframe()
```
```text
shape: (3, 3)
┌─────────────────────────┬───────────────────┬────────────────────┐
│ time                    ┆ data__effluent-ph ┆ data__effluent-tds │
│ ---                     ┆ ---               ┆ ---                │
│ datetime[ns, UTC]       ┆ f64               ┆ f64                │
╞═════════════════════════╪═══════════════════╪════════════════════╡
│ 2026-08-08 10:00:00 UTC ┆ null              ┆ 412.0              │
│ 2026-08-08 10:05:00 UTC ┆ null              ┆ 415.3              │
│ 2026-08-08 10:10:00 UTC ┆ 7.2               ┆ 418.1              │
└─────────────────────────┴───────────────────┴────────────────────┘
```

The result is a polars dataframe.
If you use pandas, convert it with `q.dataframe().to_pandas()`.
To open it in Excel, save it as a CSV file with `q.dataframe().write_csv("readings.csv")`.

The rows above only line up when the streams were read at the same moment.
[`q.data().align("5m")`](../reference/query/data-object.md#dataobjectalign) gives every stream a value at the same times,
and [`q.data().resample("1h")`](../reference/query/data-object.md#dataobjectresample) gives one value per hour.

The other format is **narrow**, which gives one row per reading.
This is useful when the streams do not share timestamps, or for text values.

```python
q.dataframe(shape="narrow")
```
```text
shape: (4, 5)
┌────────────────────┬────────────────────────┬───────────────────────┬───────────────┬────────────┐
│ data_alias         ┆ property_id            ┆ time                  ┆ value_numeric ┆ value_text │
│ ---                ┆ ---                    ┆ ---                   ┆ ---           ┆ ---        │
│ str                ┆ str                    ┆ datetime[ns, UTC]     ┆ f64           ┆ str        │
╞════════════════════╪════════════════════════╪═══════════════════════╪═══════════════╪════════════╡
│ data__effluent-tds ┆ acq:b67d0b22-3ac0-5060 ┆ 2026-08-08 10:00:00   ┆ 412.0         ┆ null       │
│                    ┆ -9618-d9…              ┆ UTC                   ┆               ┆            │
│ data__effluent-tds ┆ acq:b67d0b22-3ac0-5060 ┆ 2026-08-08 10:05:00   ┆ 415.3         ┆ null       │
│                    ┆ -9618-d9…              ┆ UTC                   ┆               ┆            │
│ data__effluent-tds ┆ acq:b67d0b22-3ac0-5060 ┆ 2026-08-08 10:10:00   ┆ 418.1         ┆ null       │
│                    ┆ -9618-d9…              ┆ UTC                   ┆               ┆            │
│ data__effluent-ph  ┆ acq:56d39005-89a9-50a3 ┆ 2026-08-08 10:10:00   ┆ 7.2           ┆ null       │
│                    ┆ -9b51-f2…              ┆ UTC                   ┆               ┆            │
└────────────────────┴────────────────────────┴───────────────────────┴───────────────┴────────────┘
```

## Selecting streams

`where()` filters the selected streams.
Only the streams matching all the given filters are kept.

By label:

```python
acq.query().measurement().where(label="effluent-tds").dataframe()
```
```text
shape: (3, 2)
┌─────────────────────────┬────────────────────┐
│ time                    ┆ data__effluent-tds │
│ ---                     ┆ ---                │
│ datetime[ns, UTC]       ┆ f64                │
╞═════════════════════════╪════════════════════╡
│ 2026-08-08 10:00:00 UTC ┆ 412.0              │
│ 2026-08-08 10:05:00 UTC ┆ 415.3              │
│ 2026-08-08 10:10:00 UTC ┆ 418.1              │
└─────────────────────────┴────────────────────┘
```

By `source_id` and `stream_name`:

```python
tds = acq.stream("lab-import", "effluent-tds")
acq.query().measurement(stream=tds).dataframe()
```

`stream=` also takes a list, to select several streams.

## Selecting a time range

`start` and `end` limit the rows by time.
Both ends are included:

```python
q.dataframe(
    start="2026-08-08 10:05",
    end="2026-08-08 10:10",
)
```
```text
shape: (2, 3)
┌─────────────────────────┬───────────────────┬────────────────────┐
│ time                    ┆ data__effluent-ph ┆ data__effluent-tds │
│ ---                     ┆ ---               ┆ ---                │
│ datetime[ns, UTC]       ┆ f64               ┆ f64                │
╞═════════════════════════╪═══════════════════╪════════════════════╡
│ 2026-08-08 10:05:00 UTC ┆ null              ┆ 415.3              │
│ 2026-08-08 10:10:00 UTC ┆ 7.2               ┆ 418.1              │
└─────────────────────────┴───────────────────┴────────────────────┘
```

`limit` and `order` give the first or the last rows.
For instance, the latest reading:

```python
q.dataframe(limit=1, order="desc")
```
```text
shape: (1, 3)
┌─────────────────────────┬───────────────────┬────────────────────┐
│ time                    ┆ data__effluent-ph ┆ data__effluent-tds │
│ ---                     ┆ ---               ┆ ---                │
│ datetime[ns, UTC]       ┆ f64               ┆ f64                │
╞═════════════════════════╪═══════════════════╪════════════════════╡
│ 2026-08-08 10:10:00 UTC ┆ 7.2               ┆ 418.1              │
└─────────────────────────┴───────────────────┴────────────────────┘
```

## Checking what a query selects

`metadata()` lists the selected streams without reading their data.
This is useful before a large read.

```python
q.metadata()
```
```text
shape: (2, 2)
┌─────────────────────────────────┬──────────────┐
│ data                            ┆ data.label   │
│ ---                             ┆ ---          │
│ str                             ┆ str          │
╞═════════════════════════════════╪══════════════╡
│ acq:b67d0b22-3ac0-5060-9618-d9… ┆ effluent-tds │
│ acq:56d39005-89a9-50a3-9b51-f2… ┆ effluent-ph  │
└─────────────────────────────────┴──────────────┘
```

To reuse a name or identifier you find in a plant model, see
[Selecting by label or URI](../how-to/explore-a-model.md#selecting-by-label-or-uri).

## Reading one stream

Pass the source ID and stream name to `acq.stream()` to get a handle for one
stream.

```python
tds = acq.stream(source="lab-import", name="effluent-tds")
tds.dataframe()
```
```text
shape: (3, 2)
┌─────────────────────────┬───────┐
│ time                    ┆ value │
│ ---                     ┆ ---   │
│ datetime[ns, UTC]       ┆ f64   │
╞═════════════════════════╪═══════╡
│ 2026-08-08 10:00:00 UTC ┆ 412.0 │
│ 2026-08-08 10:05:00 UTC ┆ 415.3 │
│ 2026-08-08 10:10:00 UTC ┆ 418.1 │
└─────────────────────────┴───────┘
```

If you already have a stream URI, pass it as `uri`, as in
`acq.stream(uri=tds.stream_uri)` for the same stream.

## Moving on

So far the streams only have a name.
The next page shows how to annotate streams with metadata, such as units and quantity kinds, and how to use this metadata in queries.

```{button-ref} inserting-metadata
:ref-type: doc
:color: primary
:outline:
:align: right

Next: Inserting Metadata →
```
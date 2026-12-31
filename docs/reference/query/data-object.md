---
title: "DataObject: values"
---

A `DataObject` holds the stream bindings and published epoch selected by
[`Query.data`](reading.md#querydata). It fetches values for that epoch and
time window the first time a method needs them. With finite epoch retention,
materialize the object before its epoch expires.
The methods that describe the streams without fetching values are on [DataObject: streams and statistics](data-object-info.md).

The examples use the [example setup](_index.md#example-setup) and this object:

```python
q = acq.query().entity("Pump", alias="pump").measurement(alias="m", quantity_kind="power")
d = q.data(start=start, end=end)
```

| Name | Description |
| --- | --- |
| [`DataObject.aliases`](#dataobjectaliases) | The data aliases in the object |
| [`DataObject[alias]`](#dataobjectalias) | The time series of one alias |
| [`DataObject.dataframe`](#dataobjectdataframe) | All time series as one table |
| [`DataObject.latest`](#dataobjectlatest) | The newest reading of each property |
| [`DataObject.resample`](#dataobjectresample) | One value per time bucket |
| [`DataObject.align`](#dataobjectalign) | A value of every property at the same times |
| [`DataObject.changes`](#dataobjectchanges) | Only the readings where the value changed |
| [`DataObject.by`](#dataobjectby) | Split the object by entity |
| [`DataObject.units`](#dataobjectunits) | The units of each alias |
| [`DataObject.convert_to`](#dataobjectconvert_to) | Convert values to another unit |

A data alias is the alias of a measurement node of the query. One alias can cover several properties, and so several streams.

## `DataObject.aliases`

```python
DataObject.aliases
```

The data aliases in the object, sorted. This is a property, not a method. It does not fetch values.

The object also works like a collection of its aliases: `len(d)` is the number of aliases, `alias in d` tests for one, and `for alias in d` goes through them.

**Returns**

`list[str]`.

**Example**

```python
d.aliases
```

```text
['m']
```

```python
len(d), "m" in d, list(d)
```

```text
(1, True, ['m'])
```

## `DataObject[alias]`

```python
DataObject[alias]
```

Returns the time series of one data alias.

**Parameters**

- `alias` (`str`): a data alias of the object.

**Returns**

`polars.DataFrame` with the columns `time`, `value` and `property_uri`, sorted by `time`. There is one row per reading and property. `value` is a number column, or a text column when the alias has text values. An alias with no readings in the window gives a table with no rows.

**Raises**

- `KeyError`: when `alias` is not a data alias of the object.

**Example**

```python
d["m"].head(3)
```

```text
shape: (3, 3)
┌─────────────────────────┬───────────────┬──────────────────────────────┐
│ time                    ┆ value         ┆ property_uri                 │
│ ---                     ┆ ---           ┆ ---                          │
│ datetime[μs, UTC]       ┆ f64           ┆ str                          │
╞═════════════════════════╪═══════════════╪══════════════════════════════╡
│ 2026-01-01 00:00:00 UTC ┆ 1.1718e6      ┆ urn:swro/P1-mechanical-power │
│ 2026-01-01 00:00:00 UTC ┆ 102904.298764 ┆ urn:swro/P2-mechanical-power │
│ 2026-01-01 00:10:00 UTC ┆ 1.1571e6      ┆ urn:swro/P1-mechanical-power │
└─────────────────────────┴───────────────┴──────────────────────────────┘
```

## `DataObject.dataframe`

```python
DataObject.dataframe(shape="wide", *, start=None, end=None, limit=None,
                     order="asc", include_stream=False, compact=True, streams=None)
```

Returns all time series of the object as one table. The parameters shared with [`Query.dataframe`](reading.md#querydataframe) mean the same.
Here `start`, `end`, `limit` and `order` select from the values the object already fetched. They cannot reach outside the window given to `data()`.

**Parameters**

- `shape` (`str`, default `"wide"`): the layout of the table.
  - `"wide"`: a `time` column and one column per property. The column is named `<alias>__<label>`, with the CURIE of the property when it has no label.
  - `"narrow"`: one row per reading, with the columns `data_alias`, `property_id`, `time`, `value_numeric` and `value_text`.
- `start` (`datetime | str | None`, default `None`): keep readings at or after this time.
- `end` (`datetime | str | None`, default `None`): keep readings at or before this time.
- `limit` (`int | None`, default `None`): keep at most this many readings per stream, counted in the direction of `order`.
- `order` (`str`, default `"asc"`): `"asc"` sorts oldest first, `"desc"` newest first.
- `include_stream` (`bool`, default `False`): in the narrow layout, add a `stream` column with the stream of each reading.
- `compact` (`bool`, default `True`): `True` shows CURIEs and labels. With `False`, the narrow layout has full URIs and these columns: `data_alias`, `property_uri`, `stream_uri`, one `entity__<alias>` column per entity node, `time`, `value_numeric` and `value_text`.
- `streams` (`int | str | Stream | list | None`, default `None`): keep only these streams. A stream is given by its number in the `stream` column of [`DataObject.stream_info`](data-object-info.md#dataobjectstream_info), its stream URI, or a `Stream` from `acq.stream(source_id, stream_name)`. A list can mix them.

**Returns**

`polars.DataFrame`. When no reading is left, the table has no rows and the columns of the narrow layout with full URIs, whatever `shape` is.

**Raises**

- `KeyError`: when `streams` has a number or URI that is not in the object.
- `TypeError`: when an entry of `streams` is not a number, a string or a `Stream`.

**Example**

```python
d.dataframe().head(3)
```

```text
shape: (3, 3)
┌─────────────────────────┬────────────────────────┬────────────────────────┐
│ time                    ┆ m__P1 mechanical power ┆ m__P2 mechanical power │
│ ---                     ┆ ---                    ┆ ---                    │
│ datetime[μs, UTC]       ┆ f64                    ┆ f64                    │
╞═════════════════════════╪════════════════════════╪════════════════════════╡
│ 2026-01-01 00:00:00 UTC ┆ 1.1718e6               ┆ 102904.298764          │
│ 2026-01-01 00:10:00 UTC ┆ 1.1571e6               ┆ 94544.141316           │
│ 2026-01-01 00:20:00 UTC ┆ 1.1594e6               ┆ 100394.429969          │
└─────────────────────────┴────────────────────────┴────────────────────────┘
```

One stream, by its number:

```python
d.dataframe(streams=[0], limit=2)
```

```text
shape: (2, 2)
┌─────────────────────────┬────────────────────────┐
│ time                    ┆ m__P1 mechanical power │
│ ---                     ┆ ---                    │
│ datetime[μs, UTC]       ┆ f64                    │
╞═════════════════════════╪════════════════════════╡
│ 2026-01-01 00:00:00 UTC ┆ 1.1718e6               │
│ 2026-01-01 00:10:00 UTC ┆ 1.1571e6               │
└─────────────────────────┴────────────────────────┘
```

## `DataObject.latest`

```python
DataObject.latest(alias=None, *, streams=None)
```

Returns the newest reading of each property. It asks the server for one reading per stream, so it does not fetch the whole window.
The `start` and `end` given to `data()` still apply: the result is the newest reading inside them. The `limit` and `order` given to `data()` do not affect it.

**Parameters**

- `alias` (`str | None`, default `None`): return only the properties of this data alias. The default is every alias.
- `streams` (`int | str | Stream | list | None`, default `None`): use only these streams, as in [`DataObject.dataframe`](#dataobjectdataframe).

**Returns**

`polars.DataFrame`. Without `alias` the columns are `data_alias`, `property_uri`, `time` and `value`. With `alias` they are `time`, `value` and `property_uri`.

**Raises**

- `KeyError`: when `alias` is not a data alias of the object, or `streams` has a number or URI that is not in the object.

**Example**

```python
d.latest()
```

```text
shape: (2, 4)
┌────────────┬──────────────────────────────┬─────────────────────────┬───────────────┐
│ data_alias ┆ property_uri                 ┆ time                    ┆ value         │
│ ---        ┆ ---                          ┆ ---                     ┆ ---           │
│ str        ┆ str                          ┆ datetime[μs, UTC]       ┆ f64           │
╞════════════╪══════════════════════════════╪═════════════════════════╪═══════════════╡
│ m          ┆ urn:swro/P1-mechanical-power ┆ 2026-01-01 23:50:00 UTC ┆ 1.2228e6      │
│ m          ┆ urn:swro/P2-mechanical-power ┆ 2026-01-01 23:50:00 UTC ┆ 111408.133189 │
└────────────┴──────────────────────────────┴─────────────────────────┴───────────────┘
```

## `DataObject.resample`

```python
DataObject.resample(every, agg="mean", *, origin=0, label="center")
```

Returns a new `DataObject` with one value per time bucket of each property. The original object is not changed.
The server computes the values from the stored readings when they are first needed, and only the values are sent.

- A bucket without readings has no row. To get the same times for every property, use [`DataObject.align`](#dataobjectalign).
- When the readings of a property come from several streams, such as a log column that was renamed, they are read as one history. The streams must have the same unit.
- A unit conversion before or after this call gives the values that converting every reading first would give.
- The `start` and `end` given to `data()` select the readings. `limit` and `order` select from the buckets.
- A bucket that is cut by `start` or `end` uses only its readings inside that range: with `start` at 10:20, the hourly bucket from 10:00 is computed from the readings from 10:20 on.

**Parameters**

- `every` (`timedelta | str`): the width of a bucket. Text is a number with `d`, `h`, `m`, `s`, `ms` or `us`, and parts can be combined: `"10s"`, `"1h30m"`.
- `agg` (`str | dict[str, str]`, default `"mean"`): how a bucket becomes one value. A dictionary has one for each data alias.
  - `"mean"`, `"median"`, `"min"`, `"max"`, `"sum"`: for numbers.
  - `"count"`: the number of readings. The result has no unit.
  - `"first"`, `"last"`: the first or last reading.
  - `"mode"`: the value read most often. When several are, the smallest of them.
  - `"closest"`: the reading closest to the label.
- `origin` (`datetime | int | str`, default `0`): a time at which a bucket starts. A number is UTC nanoseconds since the Unix epoch. With the default, hours start on the hour and days at midnight UTC.
- `label` (`str`, default `"center"`): the moment of its bucket that a value is stamped with: `"left"`, `"center"` or `"right"`. The value is the same for each.

**Returns**

`DataObject`. Its values are read like any other, with `dataframe()`, `d[alias]`, `latest()` or `by()`.

**Raises**

- `KeyError`: when `agg` has an alias that is not in the object.
- `ValueError`: when `agg` is a dictionary without one of the aliases, or an option is not one of those above.
- `ValueError`: when the object is already resampled, aligned or reduced to changes. That would average averages.

Reading the values raises `HTTPError` when `agg` needs numbers and the streams hold text. Text allows `"count"`, `"first"`, `"last"`, `"mode"` and `"closest"`.

**Example**

```python
d.resample("6h", label="left").dataframe()
```

```text
shape: (4, 3)
┌─────────────────────────┬────────────────────────┬────────────────────────┐
│ time                    ┆ m__P1 mechanical power ┆ m__P2 mechanical power │
│ ---                     ┆ ---                    ┆ ---                    │
│ datetime[ns, UTC]       ┆ f64                    ┆ f64                    │
╞═════════════════════════╪════════════════════════╪════════════════════════╡
│ 2026-01-01 00:00:00 UTC ┆ 1.1693e6               ┆ 101444.957956          │
│ 2026-01-01 06:00:00 UTC ┆ 1.2117e6               ┆ 119820.076485          │
│ 2026-01-01 12:00:00 UTC ┆ 1.2461e6               ┆ 139982.560212          │
│ 2026-01-01 18:00:00 UTC ┆ 1.2148e6               ┆ 120461.804555          │
└─────────────────────────┴────────────────────────┴────────────────────────┘
```

The highest value of each bucket, in kilowatts:

```python
d.resample("6h", "max", label="left").convert_to("kW").dataframe()
```

```text
shape: (4, 3)
┌─────────────────────────┬────────────────────────┬────────────────────────┐
│ time                    ┆ m__P1 mechanical power ┆ m__P2 mechanical power │
│ ---                     ┆ ---                    ┆ ---                    │
│ datetime[ns, UTC]       ┆ f64                    ┆ f64                    │
╞═════════════════════════╪════════════════════════╪════════════════════════╡
│ 2026-01-01 00:00:00 UTC ┆ 1212.552597            ┆ 110.942419             │
│ 2026-01-01 06:00:00 UTC ┆ 1271.87248             ┆ 151.279521             │
│ 2026-01-01 12:00:00 UTC ┆ 1267.525543            ┆ 151.867082             │
│ 2026-01-01 18:00:00 UTC ┆ 1262.151946            ┆ 140.638529             │
└─────────────────────────┴────────────────────────┴────────────────────────┘
```

## `DataObject.align`

```python
DataObject.align(every=None, agg="mean", *, fill=None, origin=0, label="center")
```

Returns a new `DataObject` with a value of every property at the same times, so that properties can be compared row by row.
The times are `origin + k * every`, from the first that any property has readings for to the last.

Each value is computed once, from the stored readings around its time. A time without readings is filled from the readings on either side of it, never from averages.
Otherwise this works like [`DataObject.resample`](#dataobjectresample).

**Parameters**

- `every` (`timedelta | str | None`, default `None`): the step between two times. By default, the median time between two readings of the stream that is read most often. The call then reads up to 1,000 of the newest readings of each stream.
- `agg` (`str | dict[str, str]`, default `"mean"`): as for `resample()`, over the readings around each time. `"interpolate"` takes the straight line between the readings before and after each time. Use it for a stream that is read less often than `every`.
- `fill` (`str | float | None | dict`, default `None`): what a time without readings gets. A dictionary has one for each data alias.
  - `None`: nothing. The value is null.
  - `"ffill"`: the last reading before it.
  - `"interpolate"`: the straight line between the last reading before it and the first one after it.
  - A number: that number, in the unit the object has when `align()` is called.
- `origin` (`datetime | int | str`, default `0`): one of the times.
- `label` (`str`, default `"center"`): which readings belong to a time. `"center"` takes those from half a step before it to half a step after it, `"left"` those of the step that starts there, and `"right"` those of the step that ends there, which uses no later readings.

Nothing is filled before the first reading of a stream, except with a number. After its last reading, only `"ffill"` and a number fill.
`"sum"` and `"count"` can be filled with a number only.

**Returns**

`DataObject`.

**Raises**

- `KeyError` and `ValueError`: as for `resample()`.
- `ValueError`: when `every` is `None` and no stream has two readings.

**Example**

The pumps are read every 10 minutes. These are their values every 15 minutes:

```python
d.align("15m", fill="interpolate").dataframe().head(4)
```

```text
shape: (4, 3)
┌─────────────────────────┬────────────────────────┬────────────────────────┐
│ time                    ┆ m__P1 mechanical power ┆ m__P2 mechanical power │
│ ---                     ┆ ---                    ┆ ---                    │
│ datetime[ns, UTC]       ┆ f64                    ┆ f64                    │
╞═════════════════════════╪════════════════════════╪════════════════════════╡
│ 2026-01-01 00:00:00 UTC ┆ 1.1718e6               ┆ 102904.298764          │
│ 2026-01-01 00:15:00 UTC ┆ 1.1582e6               ┆ 97469.285642           │
│ 2026-01-01 00:30:00 UTC ┆ 1.1603e6               ┆ 102260.043218          │
│ 2026-01-01 00:45:00 UTC ┆ 1.1740e6               ┆ 108422.114297          │
└─────────────────────────┴────────────────────────┴────────────────────────┘
```

For an object with a flow that is read every few seconds and a tank level that is read every hour, give each its own method:

```python
d.align("5m", {"flow": "mean", "level": "interpolate"})
```

## `DataObject.changes`

```python
DataObject.changes()
```

Returns a new `DataObject` with the first reading of each property and every later one whose value differs from the one before.
Use it for states and alarms, which repeat one value for a long time.

- [`latest()`](#dataobjectlatest) then gives the value now and the time since when it holds.
- A gap in the readings does not show: a pump that ran before and after it did not change.
- Text in a stream of numbers, such as a fault code, is included. To leave it out, pass `value_mode="numeric"` to `data()`.

**Parameters**

None.

**Returns**

`DataObject`.

**Raises**

- `ValueError`: when the object is already resampled, aligned or reduced to changes.

**Example**

```python
acq.register_streams([{"source_id": "plant-data", "stream_name": "P1-status", "value_kind": "text"}])
acq.insert_timeseries("plant-data", "P1-status", [
    ("2026-01-01T00:00:00Z", "ON"),
    ("2026-01-01T06:00:00Z", "ON"),
    ("2026-01-01T09:30:00Z", "OFF"),
    ("2026-01-01T10:00:00Z", "ON"),
    ("2026-01-01T18:00:00Z", "ON"),
])
status = acq.query().measurement(alias="status", stream=acq.stream("plant-data", "P1-status")).data()
status.changes()["status"]
```

```text
shape: (3, 3)
┌─────────────────────────┬───────┬─────────────────────────────────┐
│ time                    ┆ value ┆ property_uri                    │
│ ---                     ┆ ---   ┆ ---                             │
│ datetime[ns, UTC]       ┆ str   ┆ str                             │
╞═════════════════════════╪═══════╪═════════════════════════════════╡
│ 2026-01-01 00:00:00 UTC ┆ ON    ┆ urn:acquirium#e435d88d-e096-59… │
│ 2026-01-01 09:30:00 UTC ┆ OFF   ┆ urn:acquirium#e435d88d-e096-59… │
│ 2026-01-01 10:00:00 UTC ┆ ON    ┆ urn:acquirium#e435d88d-e096-59… │
└─────────────────────────┴───────┴─────────────────────────────────┘
```

## `DataObject.by`

```python
DataObject.by(entity_alias)
```

Splits the object by the matches of one entity node. Use it in a `for` loop to handle the data of each entity on its own.

**Parameters**

- `entity_alias` (`str`): the alias of an entity node of the query. [`DataObject.entity_aliases`](data-object-info.md#dataobjectentity_aliases) lists them.

**Returns**

An iterator of `(entity_uri, DataObject)` pairs, sorted by entity URI. Each `DataObject` holds only the streams of that entity.

**Raises**

- `KeyError`: when `entity_alias` is not an entity alias of the object. The error is raised when the loop starts.

**Example**

```python
for uri, sub in d.by("pump"):
    print(uri, sub.aliases, sub.total_rows)
```

```text
urn:swro/P1 ['m'] 144
urn:swro/P2 ['m'] 144
```

## `DataObject.units`

```python
DataObject.units()
```

Returns the units the values of each data alias are in. It does not fetch values.

**Parameters**

None.

**Returns**

`dict[str, list[str | None]]`: each data alias mapped to the unit URIs of its properties, without repeats. `None` stands for a property with no unit.

**Example**

```python
d.units()
```

```text
{'m': ['http://qudt.org/vocab/unit/W']}
```

## `DataObject.convert_to`

```python
DataObject.convert_to(to_unit, *, from_unit=None, alias=None)
```

Returns a new `DataObject` with values converted to another unit. The original object is not changed. Each property is converted from its own unit, so an alias with properties in different units ends up in one unit.

**Parameters**

- `to_unit` (`str`): the target unit. A unit URI, or text such as a label or symbol (`"kW"`).
- `from_unit` (`str | None`, default `None`): the unit the values are in now. The default is the unit of each property. Give it when a property has no unit.
- `alias` (`str | None`, default `None`): convert only this data alias. The default is every alias.

**Returns**

`DataObject`.

**Raises**

- `KeyError`: when `alias` is not a data alias of the object.
- `ValueError`: when `from_unit` is `None` and a property has no unit.
- `ValueError`: when the units cannot be converted into each other, or the unit text cannot be matched.
- `ValueError`: when the object was created with `cast_value="str"`.
- `ValueError`: when the values are resampled or aligned with `agg="count"`, which has no unit.

Reading the values raises `ValueError` when they are sums and the zeros of the two units differ, as for °C and °F.

**Example**

```python
kw = d.convert_to("kW")
kw.units()
```

```text
{'m': ['http://qudt.org/vocab/unit/KiloW']}
```

```python
kw.dataframe().head(2)
```

```text
shape: (2, 3)
┌─────────────────────────┬────────────────────────┬────────────────────────┐
│ time                    ┆ m__P1 mechanical power ┆ m__P2 mechanical power │
│ ---                     ┆ ---                    ┆ ---                    │
│ datetime[μs, UTC]       ┆ f64                    ┆ f64                    │
╞═════════════════════════╪════════════════════════╪════════════════════════╡
│ 2026-01-01 00:00:00 UTC ┆ 1171.789545            ┆ 102.904299             │
│ 2026-01-01 00:10:00 UTC ┆ 1157.083238            ┆ 94.544141              │
└─────────────────────────┴────────────────────────┴────────────────────────┘
```
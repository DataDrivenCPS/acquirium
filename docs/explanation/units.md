---
title: Units
---

In this article we'll describe how Acquirium handles units: where a unit is kept, what happens when a stream and its property have different units, and how values are converted.
Units are the standard units of [QUDT](https://qudt.org/).
Wherever a unit is accepted, it can be written as plain text such as "psi" or "mg/L" (see [Text matcher](text-resolution.md)).

## Where a unit is kept

A unit can be kept in two places:

- The **unit of the property** says in which unit the property is read. A query uses this one: `where(unit=...)` filters on it, `include("unit")` shows it and `units()` reports it.
- The **unit of the stream** says in which unit the values of the stream are stored.

Most of the time the two are the same, and only the first one matters.
They differ when a plant model gives a property in one unit and the source of the data reports another one.
For instance, the model has a pressure in pascals and the gauge reports psi.

## How a unit is recorded

A unit is recorded when a stream is registered, with the `unit` key of `register_streams()` or with `unit=` of `self.declare()` in a driver.
A plant model can also give the unit of a property, as `qudt:hasUnit`.

When the stream is registered on a property of the plant model, the unit you pass is compared with the unit of the property:

| the property has | you pass | result |
|---|---|---|
| no unit | a unit | the unit is written on the property |
| a unit | the same unit | the unit is also recorded as the unit of the stream |
| a unit | a different unit that can be converted to it | the unit is recorded as the unit of the stream, and the property keeps its own |
| a unit | a unit that cannot be converted to it | `ValueError`, and nothing is written |

For instance, a temperature unit on a pressure property:

```python
acq.register_streams([{
    "source_id": "scada",
    "stream_name": "PT-101",
    "property_uri": "wbs:P1-out-pressure-pa",
    "unit": "degC",
}])
```
```text
ValueError: unit mismatch for point <urn:swro/P1-out-pressure-pa>: the point has <http://qudt.org/vocab/unit/PA>, the stream provided <http://qudt.org/vocab/unit/DEG_C> and they are not convertible
```

Note that the unit is the only key that accepts a different value.
A different `quantity_kind`, `medium` or `substance` always raises a `ValueError`, because these cannot be converted.

A stream registered without a `property_uri` gets a property of its own, and the unit is written there.

## What convertible means

Two units can be converted into each other when they measure the same physical dimension.
QUDT gives every unit a dimension vector, and the server compares the two vectors.
For instance, pascal and psi are both pressures, so they are convertible.
Pascal and degree Celsius are not.

When a unit has no dimension vector, the server compares the quantity kinds of the two units instead.

## Automatic conversion

When the unit of the stream differs from the unit of the property, the values are converted while they are read.
You always get the values in the unit of the property.

The examples use the small model of [4 - Inserting a Plant Model](../tutorials/inserting-plant-model.md), where the property `wbs:P1-out-pressure-pa` is in pascals.
The stream is registered in psi:

```python
from datetime import datetime, timezone

def at(minute):
    return datetime(2026, 8, 8, 10, minute, tzinfo=timezone.utc)

acq.register_streams([{
    "source_id": "scada",
    "stream_name": "PT-101",
    "property_uri": "wbs:P1-out-pressure-pa",
    "unit": "psi",
}])
acq.insert_timeseries("scada", "PT-101", [(at(0), 14.5), (at(5), 15.0), (at(10), 100.0)])

d = acq.query().measurement(quantity_kind="pressure").data()
d.units()
```
```text
{'data': ['http://qudt.org/vocab/unit/PA']}
```

```python
d.dataframe()
```
```text
shape: (3, 2)
┌─────────────────────────┬──────────────────────────┐
│ time                    ┆ data__P1 out pressure pa │
│ ---                     ┆ ---                      │
│ datetime[μs, UTC]       ┆ f64                      │
╞═════════════════════════╪══════════════════════════╡
│ 2026-08-08 10:00:00 UTC ┆ 99973.980751             │
│ 2026-08-08 10:05:00 UTC ┆ 103421.359398            │
│ 2026-08-08 10:10:00 UTC ┆ 689475.729317            │
└─────────────────────────┴──────────────────────────┘
```

The stored values are not changed.
`acq.stream("scada", "PT-101").dataframe()` reads the stream without its property, and returns 14.5, 15.0 and 100.0.

### When the units do not convert

Registration refuses a unit that cannot be converted, so this only happens when the unit of the property is changed in the plant model afterwards.
In that case the values are returned as they are stored, with a warning:

```text
UserWarning: point <urn:swro/P1-out-pressure-pa> is annotated http://qudt.org/vocab/unit/DEG_C but its stream is stored in http://qudt.org/vocab/unit/PSI, which does not convert; the values are returned in http://qudt.org/vocab/unit/PSI
```

Be aware that `units()` still reports the unit of the property here, although the values are in the unit of the stream.
`convert_to()` raises a `ValueError` for such a property until the model is corrected.
Passing `from_unit=` states the unit of the values, for instance `convert_to("bar", from_unit="psi")`.

## Converting on request

`convert_to()` converts the values to a unit you choose.
It returns a new object and leaves the original unchanged.

```python
bar = d.convert_to("bar")
bar.units()
```
```text
{'data': ['http://qudt.org/vocab/unit/BAR']}
```

```python
bar.dataframe()
```
```text
shape: (3, 2)
┌─────────────────────────┬──────────────────────────┐
│ time                    ┆ data__P1 out pressure pa │
│ ---                     ┆ ---                      │
│ datetime[μs, UTC]       ┆ f64                      │
╞═════════════════════════╪══════════════════════════╡
│ 2026-08-08 10:00:00 UTC ┆ 0.99974                  │
│ 2026-08-08 10:05:00 UTC ┆ 1.034214                 │
│ 2026-08-08 10:10:00 UTC ┆ 6.894757                 │
└─────────────────────────┴──────────────────────────┘
```

Each property is converted from its own unit.
So a query that matches properties in different units ends up in one unit.

A property with no unit cannot be converted this way:

```text
ValueError: No unit annotation found for point <urn:swro/P1-speed> (alias 'data'). Provide from_unit explicitly.
```

Pass `from_unit=` to say which unit the values are in.

The target unit is matched as text, like any other unit.
When the text matches several units, the server picks one that can be converted from the unit of the values.
When none can be converted, `convert_to()` raises a `ValueError`.

## Correcting a unit

Sometimes a unit is simply wrong: a probe was registered in °F but reports °C, or a gauge was never given a unit.
`correct_unit()` changes the unit a stream is read in:

```python
probe = acq.stream("boiler", "temperature")
acq.correct_unit(probe, "degC")
```

A correction changes the meaning of the numbers, not the numbers.
Nothing stored is rewritten and nothing is converted when it arrives: the stored 212 is now read as 212 °C, for the whole history of the stream and for every reading after the correction.

### Recorded data needs `relabel=True`

When the stream already has readings, the correction says that all of them were misread.
So it must be asked for explicitly:

```python
acq.correct_unit(probe, "degC")
```
```text
UnitRelabelRequired: 409 error for http://127.0.0.1:8000/units/correct; response body: 1 of the 1 stream(s) whose unit changes have stored readings, recorded as <http://qudt.org/vocab/unit/DEG_F>. Pass relabel=True to read all of them as <http://qudt.org/vocab/unit/DEG_C>; the stored values stay as they are
```

```python
acq.correct_unit(probe, "degC", relabel=True)
```

`relabel` applies to that one call.
It is never saved, so a later correction asks again.
A refused correction writes nothing.
A reading that arrives while a correction is checked waits for it, so it is never missed by the check.

`None` clears the unit.
A cleared unit is absent: the values have no unit, which is not the same as a dimensionless ratio.

### What is corrected

The correction changes one stream unless you name a property:

| you pass | what changes |
|---|---|
| a stream registered without a property | the stream's own property, which only it reads |
| a stream on a shared or plant property | the stream's own unit, which must convert to the property's unit; the other streams of the property keep theirs |
| a property | the unit of the property, and so of every stream that reads it; a stream with its own unit keeps it |

A stream on a property that has a unit cannot be cleared, because it would then be read in the property's unit.
Correct the property instead.
A unit the plant model gives is corrected in the plant model, with `insert_graph` or `sparql_update`.

The old unit is removed wherever it was written, including by the registration of the stream, so it cannot come back later.
The stream reference records the correction: the unit, the unit it replaced and when (`acq:unitCorrection`, `acq:unitCorrectedFrom` and `acq:unitCorrectedAt`).
Removing the old unit and writing the new one and its record are one write: a correction that fails, or a server that stops during it, leaves the stream with its old unit, never without one.
A cleared unit is recorded as `acq:NoUnit`, so it is never mistaken for an unfinished correction.

`acq.insert_metadata(stream, {"unit": ...}, relabel=True)` and `stream.insert_metadata({"unit": ...}, relabel=True)` are the same correction.
So is `insert_metadata` with a `unit` on a property that streams read.

### Transforms recalculate

A transform reads a stream in its unit, and a canonical transform with `unit=` converts it first.
After a correction the transforms are compiled again, and those whose input now converts differently recalculate their outputs from the stored readings.
If compiling fails, the correction stays and the result reports `transform_reconciliation_error`.
Repeating the correction compiles again even though the unit is already corrected, as does a restart of the server and the next query, so derived values do not stay in the old unit.

### Drivers that disagree

A driver declares the unit of its streams each time it starts.
After a correction, the correction wins: a driver that registers the stream with another unit does not change it, and after a clear, neither does one that registers it with any unit.
The driver keeps sending readings and they are stored as sent; the stream stays active.
`acquirium driver list` notes the driver, and `acquirium driver inspect NAME` names each stream with the unit the driver supplies and the unit the server keeps.
The note goes away once the driver registers the stream in agreement: after it restarts declaring the corrected unit or no unit, or after the unit is corrected to the one the driver declares.
Registering again never accepts a conflict silently.

### Correcting, converting or normalizing

These three do different things:

- **Correct** when the unit is wrong. The numbers keep their values and get a different meaning.
- **Convert when reading** to show values in another unit: `convert_to()`, or a property unit that the stream's unit converts to. Nothing changes in storage.
- **Normalize** with a [canonical transform](../reference/transforms/outputs.md#canonical-measurements) that sets `unit=`, to keep converted values that every reader then sees.

Experiment variables are corrected by declaring them again (see [Correcting a unit](../reference/experiments/declaring-variables.md#correcting-a-unit)).

## The arithmetic

QUDT describes every unit with a multiplier and an offset, relative to the base unit of its dimension.
A value is converted through that base unit:

```text
converted = (value + from_offset) * from_multiplier / to_multiplier - to_offset
```

For instance, psi has the multiplier 6894.757 and pascal has the multiplier 1, so 14.5 psi is 14.5 * 6894.757 = 99973.98 Pa.
Only numbers are converted.

## Further reading

- [`register_streams`](../reference/client/streams.md#acquiriumregister_streams): the keys of a stream and the checks at registration.
- [`Acquirium.correct_unit`](../reference/client/metadata.md#acquiriumcorrect_unit): the full description of a unit correction.
- [`DataObject.units`](../reference/query/data-object.md#dataobjectunits) and [`DataObject.convert_to`](../reference/query/data-object.md#dataobjectconvert_to): the full description of both methods.
- [Text matcher](text-resolution.md): how the text of a unit is matched.

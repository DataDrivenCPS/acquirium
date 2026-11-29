---
title: App inputs
---

## Inputs are queries

`inputs` maps each input name to a query, written as in
[Querying Data](../../tutorials/querying-data.md). The query must have exactly
one measurement, the one the input reads; its other nodes say how that
measurement is found and grouped. Acquirium stores the query, not its
matches, and runs it again whenever the graph changes, so new matching
equipment joins the app and moved equipment moves with it. Zero matches are
valid, for example before a driver registers its streams.

Names must be nonempty. The function's frame carries each row's input name in
its `input` column, so a function with several inputs can tell their rows
apart.

A query whose measurement names a stream (`stream=`), a point (`uri=`) or an
app (`app=`) reads exactly that stage. Any other query reads the measurement's
[canonical](outputs.md#canonical-measurements) stage. An app never reads its
own outputs, even when its query would match them.

## Groups

`group` names a query alias, and each match of it gets its own calls:

- An entity alias, such as `"tank"`, gives one call per entity, with every
  row its inputs match through it. Relating several entities to one, for
  example tanks to their plant, makes a rollup.
- The measurement's alias gives one call per stream.
- `aq.ALL` gives one call over everything the inputs match.

Every input query must contain the group alias, and an alias must be an
entity in all of them or the measurement in all of them.

## An example with two inputs

Suppose the `lab` source registers two numeric streams, `reading` and `gain`,
and the plant model connects both to the same probe. The gain is the
multiplier used to correct a reading. Find each measurement and the probe it
belongs to:

```python
import acquirium as aq

readings = (
    client.query()
    .measurement(stream=client.stream(source="lab", name="reading"), alias="reading")
    .context(alias="probe")
)
gains = (
    client.query()
    .measurement(stream=client.stream(source="lab", name="gain"), alias="gain")
    .context(alias="probe")
)
```

Save this as `gain_average.py` to publish one gain per probe and timestamp:

```python
def gain_average(frame, context):
    return {"gain": frame["value"].mean()}
```

Save the calculation below as `calibrate.py`. It multiplies the reading at
the output time by the latest gain in the window.

```python
import polars as pl


def calibrate(frame, context):
    now = frame.filter(pl.col("time") == context["output_time"])
    reading = now.filter(pl.col("input") == "reading")["value"].drop_nulls()
    gain = frame.filter(pl.col("input") == "gain").sort("time")["value"].drop_nulls()
    if reading.is_empty() or gain.is_empty():
        return {"corrected": None}
    return {"corrected": reading.item() * gain[-1]}
```

The `calibration` app attaches its gain to each probe, so the `calibrated`
app finds it there with `app=` and `port=`. Its rolling window looks back one
hour, so a gain older than that is no longer applied.

```python
from calibrate import calibrate
from gain_average import gain_average

calibration = aq.App(
    name="calibration", group="probe", inputs={"gain": gains},
    outputs={"gain": aq.Output()}, function=gain_average, window=aq.Pointwise(),
)
published = (
    client.query()
    .measurement(alias="gain", app="calibration", port="gain")
    .context(alias="probe")
)
calibrated = aq.App(
    name="calibrated", group="probe",
    inputs={"reading": readings, "gain": published},
    outputs={"corrected": aq.Output()}, function=calibrate,
    window=aq.Rolling(lookback="1h", step="15m"),
)

client.deploy(calibration, calibrated)
```

`client.deploy` installs them together, in the order their queries require.
Add one gain and two readings, then read the corrected output.

```python
client.insert_timeseries("lab", "gain", [("2026-01-01T00:00:00Z", 2)])
client.insert_timeseries("lab", "reading", [
    ("2026-01-01T00:30:00Z", 3),
    ("2026-01-01T01:15:00Z", 4),
])

corrected = client.query().measurement(app="calibrated").dataframe(shape="narrow")
print(corrected.select("time", "value_numeric"))
```

The 00:30 reading uses the gain of 2 and produces 6. By 01:15, the gain is
older than the one-hour lookback, so that reading produces no output.

```text
shape: (1, 2)
┌─────────────────────────┬───────────────┐
│ time                    ┆ value_numeric │
│ ---                     ┆ ---           │
│ datetime[ns, UTC]       ┆ f64           │
╞═════════════════════════╪═══════════════╡
│ 2026-01-01 00:30:00 UTC ┆ 6.0           │
└─────────────────────────┴───────────────┘
```

## Aliases in the frame

Every alias in an input query becomes a frame column holding the entity or
point that row matched through. In the
[soft-sensor example](https://github.com/DataDrivenCPS/acquirium/blob/main/examples/soft_sensors/declarations.py),

```python
means = (client.query().entity(TANK, alias="tank")
         .related(PLANT, alias="plant", via=[PART_OF])
         .measurement(frm="tank", alias="mean", app=MEAN, port="mean"))
```

is grouped by `"plant"`: each call gets every tank's mean, and the `tank`
column says which tank each row came from. Name the relation with a predicate
list, as here, so the query is compiled exactly; a nearest search
(`nearest=True`) cannot be an app input.

## Units

The streams an input reads must share one unit. Deploying an app whose input
mixes units fails and names them. Normalize them first with an
[`aq.Canonical`](outputs.md#canonical-measurements) that sets `unit=`; the
app then reads the converted canonical values.

## Parameters

`parameters` are constants for every call, and `group_parameters` maps a
group's URI to values that override them:

```python
aq.App(
    ...,
    parameters={"limit": 5.0},
    group_parameters={"urn:bulk/loc-2": {"limit": 0.5}},
)
```

The function reads the merged values from `context["parameters"]`. A changed
value recalculates the history of the groups it reaches. Both mappings must be
JSON.

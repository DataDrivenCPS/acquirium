---
title: Transform inputs
---

## Inputs are queries

An instance's `inputs` binds each label its class declares to a query,
written as in [Querying Data](../../tutorials/querying-data.md). The query must
have exactly one measurement, the one the input reads; its other nodes say how
that measurement is found and which instance it belongs to. Acquirium stores
the query, not its matches, and runs it again whenever the graph changes, so
new matching equipment joins the transform and moved equipment moves with it.

An input can also be bound to:

- a named stream, `aq.Stream.from_source("source", "name")`, which every
  instance reads;
- another transform's output, `upstream.output("port")`. See
  [Reading another transform's output](#reading-another-transforms-output).

An input query reads each measurement's last
[canonical](outputs.md#canonical-measurements) stage, as client reads do;
[Reading stages](outputs.md#reading-stages) lists the views that read another
stage. A transform never reads its own outputs, even when its query would
match them.

## Scopes

`for_each` is a query whose last node is what each instance is for. Each
match of that node is a scope, and gets its own instance:

- A query that ends at an entity, such as
  `aq.Query().entity("tank", alias="tank")`, gives one instance per tank.
  Its outputs attach to the tank.
- A query that ends at a measurement gives one instance per point. Its
  outputs attach to the point's entity.
- Without `for_each`, the transform has one instance, whose scope is the transform name.

An input query's rows belong to the scope they match through. Build the input
from the `for_each` query, as in `tanks.measurement(alias="level")`, so each
row carries its scope. A row that does not reach a scope, such as a named
stream, is shared by every instance.

The instance's scope URI is `context["scope"]`.

## Inputs and collection inputs

A label in the class's `inputs` reads exactly one stream per instance:

- No match: the instance waits, and its status says which input it is
  waiting for. Zero matches are valid, for example before a driver registers
  its streams.
- Two or more matches: installing fails and names the streams. Narrow the
  query, or declare the label in `collection_inputs`.

A label in `collection_inputs` reads every stream that matches it for the
scope, and waits until there is at least one. Its frame carries one column per
query alias, so the calculation can tell the streams apart. A plant-wide
rollup is an unscoped transform whose collection input matches every tank:

```python
import acquirium as aq


class PlantMean(aq.Transform):
    collection_inputs = ("level",)
    outputs = {"mean": aq.Output()}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        return {"mean": inputs["level"]["value"].mean()}


tanks = aq.Query().entity("tank", alias="tank")
plant_mean = PlantMean(name="plant-mean", inputs={"level": tanks.measurement(alias="level")})
```

Each row of the `level` frame has a `tank` and a `level` column with the URIs
it matched through. Name a relation with a predicate list, as in
`.related("Tank", alias="tank", via=["contains"])`, so the query is compiled
exactly; a nearest search (`nearest=True`) cannot be a transform input.

## Reading another transform's output

`upstream.output("port")` reads an earlier transform's output stage directly, and
the configuration installs the upstream first. How the instances pair depends
on whether each transform has a `for_each`:

| Upstream | Downstream | Each downstream instance reads |
| --- | --- | --- |
| Unscoped | Unscoped | The upstream's single output |
| Unscoped | Scoped | The same upstream output, shared by every instance |
| Scoped | Scoped | The upstream instance with the same scope |
| Scoped | Unscoped | Not allowed; use a collection input with a query |

To read every scope of a scoped upstream from one instance, query its outputs
with `transform=` and `port=` in a collection input. Such a query follows the
output's canonical stage, while `upstream.output()` pins the transform's own stage.

## An example with two inputs

Suppose the `lab` source registers two numeric streams, `reading` and `gain`,
and the plant model connects both to the same probe. The gain is the
multiplier used to correct a reading. Save this as `lab.py`:

```python
import polars as pl

import acquirium as aq


class GainAverage(aq.Transform):
    inputs = ("gain",)
    outputs = {"gain": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        return {"gain": inputs["gain"]["value"].mean()}


class Calibrate(aq.Transform):
    inputs = ("reading", "gain")
    outputs = {"corrected": aq.Output()}
    # A gain older than an hour is no longer applied.
    window = aq.Rolling(lookback="1h", step="15m")

    def calculate(self, inputs, context):
        now = inputs["reading"].filter(pl.col("time") == context["output_time"])
        reading = now["value"].drop_nulls()
        gain = inputs["gain"].sort("time")["value"].drop_nulls()
        if reading.is_empty() or gain.is_empty():
            return {"corrected": None}
        return {"corrected": reading.item() * gain[-1]}


readings = (
    aq.Query()
    .measurement(stream=aq.Stream.from_source("lab", "reading"), alias="reading")
    .context(alias="probe")
)
gains = (
    aq.Query()
    .measurement(stream=aq.Stream.from_source("lab", "gain"), alias="gain")
    .context(alias="probe")
)
# One instance per probe: each query ends at the probe.
calibration = GainAverage(name="calibration", for_each=gains, inputs={"gain": gains})
calibrated = Calibrate(
    name="calibrated", for_each=readings,
    inputs={"reading": readings, "gain": calibration.output("gain")},
)
transforms = [calibration, calibrated]
```

Both transforms are scoped by probe, so each `calibrated` instance reads the gain of
the `calibration` instance for the same probe. List `transforms` in
`acquirium.toml`:

```toml
[[transforms]]
spec = "lab.py:transforms"
```

Run `acquirium reload` (or `client.reload()`) to install them. Once the
streams and the probe are registered, each transform has an instance for the probe.
Add one gain and two readings, and read the corrected output:

```python
client.insert_timeseries("lab", "gain", [("2026-01-01T00:00:00Z", 2)])
client.insert_timeseries("lab", "reading", [
    ("2026-01-01T00:30:00Z", 3),
    ("2026-01-01T01:15:00Z", 4),
])

corrected = client.query().measurement(transform="calibrated").dataframe(shape="narrow")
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

## Units

The streams an input reads must share one unit. Installing a transform whose input
mixes units fails and names them. Normalize them first with an
[`aq.CanonicalTransform`](outputs.md#canonical-measurements) that sets `unit=`; the
transform then reads the converted canonical values.

## Parameters

`parameters` are constants for every instance, and `scope_parameters` maps a
scope's URI to values that override them:

```python
import acquirium as aq

TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"


class HighTurbidity(aq.Transform):
    inputs = ("turbidity",)
    outputs = {"high": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        value = inputs["turbidity"]["value"].max()
        return {"high": value if value > context["parameters"]["threshold"] else None}


analysers = aq.Query().measurement(alias="turbidity", quantity_kind=TURBIDITY)
high_turbidity = HighTurbidity(
    name="high-turbidity",
    for_each=analysers,
    inputs={"turbidity": analysers},
    parameters={"threshold": 5.0},
    scope_parameters={"urn:bulk/loc-2": {"threshold": 0.5}},
)
```

The calculation reads the merged values from `context["parameters"]`. A
changed value recalculates the history of the instances it reaches. Both
mappings must be JSON.

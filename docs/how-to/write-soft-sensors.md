---
title: Write a soft sensor
---

Use an Acquirium transform to keep a derived stream up to date as source data
arrives or is corrected. The example below calculates a four-second mean
and raises an alarm when the mean exceeds a limit. Adapt its queries,
window, and outputs to your own streams.

If you haven't installed a transform before, start with [Build your first soft
sensor](../tutorials/advanced/first-soft-sensor.md). All commands below run from
the repository root.

## Transform classes

Save this as `examples/transformation/wave_calculations.py`, beside the
sine-wave server's configuration. Each class declares its input labels, its
output ports, and its window; `calculate` returns a dict with every port.

```python
import acquirium as aq


class BucketMean(aq.Transform):
    inputs = ("wave",)
    outputs = {"mean": aq.Output()}
    window = aq.FixedBucket("4s")

    def calculate(self, inputs, context):
        return {"mean": inputs["wave"]["value"].mean()}


class HighMean(aq.Transform):
    inputs = ("mean",)
    outputs = {"alarm": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        value = inputs["mean"]["value"].drop_nulls().first()
        limit = context["parameters"]["limit"]
        return {"alarm": value if value is not None and value > limit else None}
```

Test the calculation on a small local frame before installing it:

```python
import polars as pl
from examples.transformation.wave_calculations import BucketMean

frame = pl.DataFrame({
    "time": ["2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z", "2026-01-01T00:00:04Z"],
    "value": [0.0, 1.0, 0.25],
})
result = BucketMean.simulate(inputs={"wave": frame})
assert result["mean"]["value"].to_list() == [0.5, 0.25]
```

See [Try a transform before deployment](simulate-transforms.md) to run on
stored readings, and the
[calculation reference](../reference/transforms/transform-class.md#calculations)
for frame columns, context fields, and code-capture rules.

## Bind the classes to streams

A class defines *what* to calculate; an instance binds it to *which* streams
and scopes. Add the instances to the end of
`examples/transformation/wave_calculations.py`:

```python
wave = aq.Query().measurement(alias="wave", uri="urn:example:sine-wave")
mean = BucketMean(name="wave-mean", for_each=wave, inputs={"wave": wave})
high = HighMean(
    name="high-mean", for_each=wave,
    inputs={"mean": mean.output("mean")},
    parameters={"limit": 0.5},
)
transforms = [mean, high]
```

`aq.Query()` builds a client-free query that the server resolves on install.
`for_each` creates one instance per match of its last node (one per stream
here, or one per tank for `aq.Query().entity("tank", alias="tank")`). Omit
`for_each` for a single global instance. See
[scopes](../reference/transforms/inputs.md#scopes).

| Use case | Window | Result timestamp |
| --- | --- | --- |
| Convert or check each reading | `aq.Pointwise()` | The sample timestamp |
| Summarize regular intervals | `aq.FixedBucket("4s")` | The start of each bucket |
| Calculate a moving statistic | `aq.Rolling(lookback="4s", step="2s")` | Each grid point |

## Install the transforms

[Start the sine-wave server](../tutorials/advanced/first-soft-sensor.md#start-the-server)
from the repository root, then list `transforms` in
`examples/transformation/acquirium.toml` (replacing any earlier `[[transforms]]`
entries if starting fresh):

```toml
[[transforms]]
spec = "wave_calculations.py:transforms"
```

Reload the server and query both derived streams:

```sh
uv run --locked acquirium reload --config examples/transformation/acquirium.toml
```

```python
import acquirium as aq

client = aq.Acquirium(server_url="127.0.0.1", server_port=8000)
print(client.query().measurement(alias="mean", transform="wave-mean").dataframe().tail(3))
print(client.query().measurement(alias="alarm", transform="high-mean").dataframe().tail(3))
```

```text
shape: (3, 2)
┌─────────────────────────┬──────────────────────┐
│ time                    ┆ mean__wave-mean mean │
│ ---                     ┆ ---                  │
│ datetime[ns, UTC]       ┆ f64                  │
╞═════════════════════════╪══════════════════════╡
│ 2026-12-17 09:00:00 UTC ┆ 0.603553             │
│ 2026-12-17 09:00:04 UTC ┆ -0.603553            │
│ 2026-12-17 09:00:08 UTC ┆ 0.603553             │
└─────────────────────────┴──────────────────────┘
shape: (2, 2)
┌─────────────────────────┬────────────────────────┐
│ time                    ┆ alarm__high-mean alarm │
│ ---                     ┆ ---                    │
│ datetime[ns, UTC]       ┆ f64                    │
╞═════════════════════════╪════════════════════════╡
│ 2026-12-17 09:00:00 UTC ┆ 0.603553               │
│ 2026-12-17 09:00:08 UTC ┆ 0.603553               │
└─────────────────────────┴────────────────────────┘
```

(`high-mean` outputs rows only when the four-second mean exceeds `0.5`; if a
late correction lowers the mean below `0.5`, Acquirium retracts that alarm row.)

## Chain transforms and canonical streams

`mean.output("mean")` reads the `wave-mean` instance for the same scope, and
reload installs `wave-mean` first. Because a transform's outputs are
measurements, queries can also find them by transform and port:

```python
means = (client.query().measurement(alias="wave", uri="urn:example:sine-wave")
         .measurement(frm="wave", alias="mean", transform="wave-mean", port="mean"))
```

<<<<<<< HEAD
See [where outputs attach](../reference/transforms/outputs.md#where-outputs-attach).
To replace a measurement's default reading with a cleaned version while keeping
`view("raw")` for the originals, subclass
[`aq.CanonicalTransform`](../reference/transforms/outputs.md#canonical-measurements).
=======
A transform scoped by an entity attaches its outputs to that entity instead, so
`.entity(...).measurement(transform=..., port=...)` finds them; see
[where outputs attach](../reference/transforms/outputs.md#where-outputs-attach). A
query follows the output's canonical stage, while `output()` reads the transform's
own stage.

The alarm stores the mean only where it exceeds the limit. When a correction
takes the mean below it, Acquirium retracts that alarm row.

For a cleaning stage that becomes the default value for an existing
measurement, use [`aq.CanonicalTransform`](../reference/transforms/outputs.md#canonical-measurements).
Read with `view("raw")` to see the originals. The [turbidity tutorial](../tutorials/turbidity.md) follows a correction through a cleaner and an alarm.
>>>>>>> 5d622785 (Run tank, membrane and turbidity examples against shared tested declarations)

## Publish multiple outputs

When several outputs share the same inputs and window, declare multiple ports
in `outputs` and return every key from `calculate`:

```python
class Summary(aq.Transform):
    inputs = ("wave",)
    outputs = {"mean": aq.Output(label="Mean signal"), "peak": aq.Output(label="Peak signal")}
    window = aq.FixedBucket("4s")

    def calculate(self, inputs, context):
        values = inputs["wave"]["value"].drop_nulls()
        return {"mean": values.mean(), "peak": values.max()}
```

Read a specific port downstream with `summary.output("peak")`, or query with
`transform=` and `port=`.

## Set parameters by scope

`parameters` sets defaults for every instance, and `scope_parameters` maps
individual scope URIs to overrides; both arrive merged in
`context["parameters"]`. In the
[turbidity alarm](../tutorials/turbidity.md#sustained-turbidity-threshold), the
combined outlet uses a limit of 0.3 NTU for five minutes, while the filters use
0.5 NTU for fifteen minutes, both using the same class.

Preview raising the alarm limit from `0.5` to `0.6` before editing the file:

```python
from examples.transformation.wave_calculations import HighMean, mean, wave

higher = HighMean(
    name="high-mean",
    for_each=wave,
    inputs={"mean": mean.output("mean")},
    parameters={"limit": 0.6},
)
print(client.preview(mean, higher))
```

Example output, abbreviated. The window count depends on how long the
driver has been running.

```text
Deployment preview
  1 redefined · 1 unchanged

Direct
  high-mean            redefined · ≤ 2 windows · ≤ 2 input rows
                       limit: 0.5 → 0.6
```

Both transforms share `wave_calculations.py`, yet changing only `high-mean`'s
parameter leaves `wave-mean` untouched:

```text
Sine wave ──► wave-mean ──► high-mean
              UNCHANGED     REBUILD
```

## Carry results forward

For a smoother or running total, add `previous` as a fourth parameter to
`calculate`; windows then run in timestamp order and
`previous.value(port, default)` returns the prior window's output. See
[sequential calculations](../reference/transforms/transform-class.md#sequential-calculations).

Continue with [Install, inspect, and repair transforms](check-deploy-transforms.md)
to preview edits, monitor progress, and recover from failures.

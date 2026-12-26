---
title: Write a soft sensor
---

Use an Acquirium transform to keep a derived stream up to date as source data
arrives or is corrected. The example below calculates a four-second mean
and publishes an alarm when the mean exceeds a limit. Adapt its queries,
window, and outputs to your own streams.

If you haven't installed a transform before, start with [Build your first soft
sensor](../tutorials/advanced/first-soft-sensor.md).

## Transform classes

Save this as `examples/transformation/wave_calculations.py`, beside the
sine-wave server's configuration. Each class declares its input labels, its
output ports and its window, and `calculate` returns a dict with a value for
every port.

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

`inputs` maps each label to a Polars frame of the window's readings, whose
`time` column holds the original UTC sample timestamps. Each value returned
is stamped at `context["output_time"]`, the timestamp chosen by the window.
Returning `None` clears the result for that port and timestamp.

Try the calculation on a small frame before installing it. The class method
applies the four-second windows and checks the results locally.

```python
import polars as pl
from wave_calculations import BucketMean

frame = pl.DataFrame({"time": [0, 1_000_000_000, 4_000_000_000],
                      "value": [0.0, 1.0, 0.25]})
result = BucketMean.simulate(inputs={"wave": frame})
assert result["mean"]["value"].to_list() == [0.5, 0.25]
```

You can also [try stored readings and compare results](simulate-transforms.md).
Installing captures the whole file, the local modules it imports, and the
versions of the libraries it uses. Reloading after a change to a definition
the calculation uses recalculates its history. See the
[calculation reference](../reference/transforms/transform-class.md#calculations) for the
frame columns and context fields.

## Bind the classes to streams

A class says what to calculate. An instance says which streams each input
reads and which entity or measurement it runs for. Add the instances to the
end of `wave_calculations.py`:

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

`aq.Query()` builds a query without a client; the server resolves any text in
it, such as `"tank"`, and runs it when it installs the transforms.

`for_each` names what each instance is for: one instance per match of the
query's last node. A query that ends at a measurement, as here, gives one
instance per stream. One that ends at an entity, such as
`aq.Query().entity("tank", alias="tank")`, gives one per tank. Without
`for_each`, the transform has one instance. See [scopes](../reference/transforms/inputs.md#scopes).

| Use case | Window | Result timestamp |
| --- | --- | --- |
| Convert or check each reading | `aq.Pointwise()` | The sample timestamp |
| Summarize regular intervals | `aq.FixedBucket("4s")` | The start of each bucket |
| Calculate a moving statistic | `aq.Rolling(lookback="4s", step="2s")` | Each point on the configured time grid |

Fixed buckets update as readings arrive. A rolling window can include
`lookahead` when a result needs later samples, as it does for interpolation.
A correction revisits each window that reads the affected sample.

## Install the transforms

[Start the sine-wave server](../tutorials/advanced/first-soft-sensor.md#start-the-server)
from the repository root. Then list `transforms` in
`examples/transformation/acquirium.toml`:

```toml
[[transforms]]
spec = "wave_calculations.py:transforms"
```

Install it on the running server, and read the results:

```sh
uv run --locked acquirium reload --config examples/transformation/acquirium.toml
```

```python
import acquirium as aq

client = aq.Acquirium(server_url="127.0.0.1", server_port=8000)
print(client.query().measurement(alias="mean", transform="wave-mean").dataframe().tail())
print(client.query().measurement(alias="alarm", transform="high-mean").dataframe().tail())
```

The server installs the transforms again whenever it starts. A reload installs
exactly what the configuration lists: removing the entry and reloading
removes both transforms.

## Chain transforms

`mean.output("mean")` reads the `wave-mean` instance for the same scope, and
the reload installs `wave-mean` first. A transform's outputs are also measurements
like any other, so a query can find them by transform and port. Scoped by
measurement, the mean attaches to the wave's point, so a query starts there:

```python
means = (client.query().measurement(alias="wave", uri="urn:example:sine-wave")
         .measurement(frm="wave", alias="mean", transform="wave-mean", port="mean"))
```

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

## Publish multiple outputs

When several results share the same inputs and window, declare a port for
each one, and return every key from `calculate`:

```python
class Summary(aq.Transform):
    inputs = ("wave",)
    outputs = {"mean": aq.Output(label="Mean signal"), "peak": aq.Output(label="Peak signal")}
    window = aq.FixedBucket("4s")

    def calculate(self, inputs, context):
        values = inputs["wave"]["value"].drop_nulls()
        return {"mean": values.mean(), "peak": values.max()}
```

Read one port in another transform with `summary.output("peak")`, or with a query
naming `transform=` and `port=`. The
[bulk-ingest benchmark](https://github.com/DataDrivenCPS/acquirium/tree/main/benchmarks/bulk_ingest)
chains a gap filler and publishes mean, maximum, and reporting count together.

## Set parameters by scope

`parameters=` sets constants for every instance, and `scope_parameters=` maps
a scope's URI to values that override them. `calculate` reads the merged
values from `context["parameters"]`. In the [turbidity alarm](../tutorials/turbidity.md#sustained-turbidity-threshold), the
combined outlet uses a limit of 0.3 NTU for five minutes, while the filters use
0.5 NTU for fifteen minutes. Both use the same class.

Changing a parameter and reloading recalculates the history of the instances
it reaches. Preview a change before you edit the file; the report lists every
instance's scope, so you can check the URIs to key `scope_parameters` by:

```python
from wave_calculations import HighMean, mean, wave

higher = HighMean(name="high-mean", for_each=wave, inputs={"mean": mean.output("mean")},
                  parameters={"limit": 0.6})
for report in client.preview(mean, higher):
    print(report["name"], [(i["scope"], i["work"]["change"]) for i in report["instances"]])
```

```text
wave-mean [('urn:example:sine-wave', 'unchanged')]
high-mean [('urn:example:sine-wave', 'redefined')]
```

Editing the file changes every class in it, so a reload after editing the
limit there recalculates `wave-mean` too. Keep the instances in a file of
their own, importing the classes, when you change them often.

## Carry results forward

For a smoother or running total, give `calculate` a fourth parameter,
`previous`. Its windows then run in time order, and
`previous.value(port, default)` reads the prior window's output. See
[sequential calculations](../reference/transforms/transform-class.md#sequential-calculations).

To preview a change, inspect installed transforms, or recover a failed transform, see
[Install and inspect transforms](check-deploy-transforms.md). For diagrams of scopes
and timestamps, see [Soft sensor inputs](../explanation/soft-sensor-inputs.md).

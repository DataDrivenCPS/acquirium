---
title: Write a soft sensor
---

Use an Acquirium app to keep a derived stream up to date as source data
arrives or is corrected. The example below calculates a four-second mean
and publishes an alarm when the mean exceeds a limit. Adapt its queries,
window, and outputs to your own streams.

If you haven't deployed an app before, start with [Build your first soft
sensor](../tutorials/advanced/first-app.md).

## Python functions

Save this as `wave_calculations.py`. Each function returns a dict with a
value for every output port.

```python
def bucket_mean(frame, context):
    return {"mean": frame["value"].mean()}


def high_mean(frame, context):
    value = frame["value"].drop_nulls().first()
    return {"alarm": value if value is not None and value > 0.5 else None}
```

Each value is stamped at `context["output_time"]`, the timestamp chosen by the
window. The input frame is a Polars frame whose `time` column holds the
original UTC sample timestamps. Returning `None` clears the result for that
port and timestamp. Test a calculation on a small frame before deploying it.

```python
import polars as pl
from wave_calculations import bucket_mean

assert bucket_mean(pl.DataFrame({"value": [0.0, 1.0]}), {}) == {"mean": 0.5}
```

Deploying captures the whole file, the local modules it imports, and the
versions of the libraries it imports. Editing any of them and deploying again
recalculates the app's history. Keep the code that deploys the apps, which
may change often, in a separate script or session. See the
[function reference](../reference/apps/app-class.md#functions) for the frame
columns and context fields.

## Choose inputs and windows

To run the examples, [start the sine-wave server](../tutorials/advanced/first-app.md#start-the-server)
from the repository root.

In another terminal, start a Python session in the directory containing
`wave_calculations.py`. Connect to the server, write a query, and deploy.

```python
import acquirium as aq
from wave_calculations import bucket_mean, high_mean

client = aq.Acquirium(server_url="127.0.0.1", server_port=8000)
wave = client.query().measurement(alias="wave", uri="urn:example:sine-wave")
mean = aq.App(
    name="wave-mean",
    group="wave",
    inputs={"wave": wave},
    outputs={"mean": aq.Output()},
    function=bucket_mean,
    window=aq.FixedBucket("4s"),
)
client.deploy(mean)
print(client.query().measurement(alias="mean", app=mean.name).dataframe().tail())
```

`group` names the query alias each calculation is for. The measurement's
alias gives each matched stream its own calculation. An entity alias gives
one result per entity, such as one average per tank, and `aq.ALL` gives one
result over everything matched. For several named inputs, see
[app inputs](../reference/apps/inputs.md).

| Use case | Window | Result timestamp |
| --- | --- | --- |
| Convert or check each reading | `aq.Pointwise()` | The sample timestamp |
| Summarize regular intervals | `aq.FixedBucket("4s")` | The start of each bucket |
| Calculate a moving statistic | `aq.Rolling(lookback="4s", step="2s")` | Each point on the configured time grid |

Fixed buckets update as readings arrive. A rolling window can include
`lookahead` when a result needs later samples, as it does for interpolation.
A correction revisits each window that reads the affected sample.

## Chain apps

An app's outputs are measurements like any other. Query for them by app and
port to reuse one calculation's result in another. Grouped by measurement,
the mean attaches to the wave's point, so the next query starts there:

```python
means = (client.query().measurement(alias="wave", uri="urn:example:sine-wave")
         .measurement(frm="wave", alias="mean", app="wave-mean", port="mean"))
high = aq.App(
    name="high-mean",
    group="wave",
    inputs={"mean": means},
    outputs={"alarm": aq.Output()},
    function=high_mean,
    window=aq.Pointwise(),
)
client.deploy(high)
print(client.query().measurement(alias="alarm", app=high.name).dataframe().tail())
```

An app grouped by an entity attaches its outputs to that entity instead, so
`.entity(...).measurement(app=..., port=...)` finds them; see
[where outputs attach](../reference/apps/outputs.md#where-outputs-attach).
`client.deploy(mean, high)` would deploy both at once, in order.

The alarm stores the mean only where it exceeds 0.5. When a correction takes
the mean below the threshold, Acquirium retracts that alarm row. To act on
those changes, use the [streaming change feed](consume-streaming-changes.md).

For a cleaning stage that becomes the default value for an existing
measurement, use [`aq.Canonical`](../reference/apps/outputs.md#canonical-measurements).
Read with `view("raw")` to see the originals. The [turbidity pipeline
tutorial](../tutorials/turbidity.md) walks through cleaning, interpolation,
and a sustained alarm.

## Publish multiple outputs

When several results share the same inputs and window, declare a port for each
one. For example, declare `outputs={"mean": aq.Output(label="Mean signal"),
"peak": aq.Output(label="Peak signal")}` and return both keys from the function.

```python
def summarize(frame, context):
    values = frame["value"].drop_nulls()
    return {"mean": values.mean(), "peak": values.max()}
```

Query with `app=` and `port=` to feed one port to another app. The
[bulk-ingest example](https://github.com/DataDrivenCPS/acquirium/tree/main/examples/bulk_ingest)
chains a gap filler and publishes mean, maximum, and reporting count together.

## Set parameters by group

`parameters=` sets constants for every group, and `group_parameters=` maps a
group's URI to values that override them. The function reads the merged
values from `context["parameters"]`. In the
[turbidity alarm](../tutorials/turbidity.md#sustained-turbidity-threshold), the
combined outlet uses a limit of 0.3 NTU for five minutes, while the filters use
0.5 NTU for fifteen minutes. Both use the same Python function.

Updating a group's parameters and redeploying recalculates its stored
history. A preview lists the groups, so you can check their URIs:

```python
print(client.preview(mean)[0]["groups"])
```

## Carry results forward

For a smoother or running total, give the function a third parameter named
`previous`. Its windows then run in time order, and
`previous.value(port, default)` reads the prior window's output. See
[sequential functions](../reference/apps/app-class.md#sequential-functions).

To preview a change, inspect deployment, or recover a failed app, see
[App deployment and recovery](check-deploy-apps.md). For diagrams of grouping
and timestamps, see [Soft sensor inputs](../explanation/soft-sensor-inputs.md).

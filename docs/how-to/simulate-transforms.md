---
title: Try a transform before deployment
---

Suppose you want to change how many principal components a building's
anomaly detector keeps. You need to see the scores, especially around a
known fault. Run the proposed Python calculation locally with `simulate`.
You can use your own frames or read from Acquirium. Neither trial installs
a transform, writes readings or runs downstream calculations.

The snippets below run in order from `examples/building_pca` in a checkout.
Activate the [checkout environment](../getting-started.md#install)
first. Save the Python blocks in order as one script in that directory.

## Develop on local frames

Start with the example's [PCA class](https://github.com/DataDrivenCPS/acquirium/blob/main/examples/building_pca/declarations.py)
or define an independent transform in a notebook cell. A class can run
without a client, graph, database or deployment.

```python
from datetime import datetime, timezone
import polars as pl
import acquirium as aq

from declarations import PCAScore, SOURCE, score
from readings import readings

times, signals = readings()

# Build a wide table with a UTC time column and one column per sensor,
# named by stream URI (as required by collection inputs in simulate()).
df = pl.DataFrame({"time": pl.Series(times).cast(pl.Datetime("ns", "UTC"))})
for name, values in signals.items():
    stream_uri = str(aq.Stream.from_source(SOURCE, name))
    df = df.with_columns(pl.Series(stream_uri, values))

# Keep September through October 1: 30 days of training data plus the day to score.
df = df.filter(
    (pl.col("time") >= datetime(2025, 9, 1, tzinfo=timezone.utc))
    & (pl.col("time") < datetime(2025, 10, 2, tzinfo=timezone.utc))
)

day = [("2025-10-01", "2025-10-02")]
local = PCAScore.simulate(
    inputs={"sensors": df}, parameters={"components": 2}, ranges=day,
)
print(local["score"].head(3))
```
```text
shape: (3, 3)
┌─────────────────────────┬──────────┬──────┐
│ time                    ┆ value    ┆ text │
│ ---                     ┆ ---      ┆ ---  │
│ datetime[ns, UTC]       ┆ f64      ┆ str  │
╞═════════════════════════╪══════════╪══════╡
│ 2025-10-01 00:00:00 UTC ┆ 0.009962 ┆ null │
│ 2025-10-01 01:00:00 UTC ┆ 0.012236 ┆ null │
│ 2025-10-01 02:00:00 UTC ┆ 0.041765 ┆ null │
└─────────────────────────┴──────────┴──────┘
```

The wide frame has one column per sensor. Use the units the calculation
expects. The first score needs September's training data, even though
`ranges` asks for only October 1. Its hourly grid produces 24 rows.
With less history the calculation receives what is available and can
return `None` for an unreliable score. See
[local inputs](../reference/transforms/transform-class.md#offline-simulation)
for pandas indexes, long frames and independent sensor clocks.

## Discover scopes and try stored readings

Start a disposable server. Give it the same training period and the
same four sensors as the local calculation. A temporary configuration
points to the example's declarations without changing the checkout.

```python
import json
from pathlib import Path
import tempfile

scratch = tempfile.TemporaryDirectory()
config = Path(scratch.name) / "acquirium.toml"
spec = str(Path("declarations.py").resolve()) + ":transforms"
config.write_text(f"[[transforms]]\nspec = {json.dumps(spec)}\n")
client = aq.init(config, data_dir=scratch.name, exact_only=True)
# Register the four sensor streams and insert the same September–October 1 readings.
streams = []
batch = {}
timestamps = df["time"].to_list()
for name in signals:
    streams.append({
        "source_id": SOURCE,
        "stream_name": name,
        "property_uri": f"urn:building-pca:{name}",
        "value_kind": "numeric",
        "data_source": SOURCE,
    })
    stream_uri = str(aq.Stream.from_source(SOURCE, name))
    batch[name] = list(zip(timestamps, df[stream_uri].to_list()))

client.register_streams(streams)
client.insert_graph_file("metadata.ttl", source_id="building-pca-layout")
result = client.insert_timeseries_batch(SOURCE, batch)
client.wait(result, built=True, timeout=120)
```

The declaration `score` binds the sensors by building. Use the proposed
instance to check what would match, or an installed name to inspect its
bindings. A ready scope has all required inputs. Its stored results might
still be catching up.

```python
print(client.scopes(score))
print(client.scopes("building-pca-score", ready_only=True))
building = client.scopes(score, ready_only=True)[0]
trial = client.simulate(score, scope=building, ranges=day)
assert trial["score"].equals(local["score"])
```

If several scopes match, iterate explicitly. Each call takes a fresh
snapshot. You can also loop over parameter values.

```python
for site in client.scopes(score, ready_only=True):
    for k in (1, 2, 3):
        result = client.simulate(score, scope=site, ranges=day,
                                 parameters={"components": k})
        print(site, k, result["score"]["value"].mean())
```

An override lasts for one call. It leaves other declaration and scope
parameters in effect. Only local code runs. The client reads successive
batches and reuses overlapping history. Allow memory for a window's data,
the calculation's temporary arrays, the input batches and all returned rows.
When comparing, allow for the selected stored results and alignment too.

## Compare with the installed calculation

With `compare=True`, Acquirium uses the installed transform with the same
name and scope. To compare a differently named candidate, pass the installed
name, here `compare="building-pca-score"`.

```python
changes = client.simulate(
    score, scope=building, ranges=day, parameters={"components": 1}, compare=True,
)["score"]
print(changes.filter(pl.col("status") != "unchanged"))
```

| October 1 (UTC) | Stored, 2 components | Trial, 1 component |
| --- | ---: | ---: |
| 00:00, before the fault | 0.01 | 1.19 |
| 13:00, after the fault | 1.57 | 1.99 |

With an alarm threshold of 1, the trial would trigger a false alarm at midnight.

The trial leaves the two-component model installed. [Recomputing history](check-deploy-transforms.md#recompute-history)
would still use two components. To deploy a new setting, edit the declaration
and preview the reload.

The stored scores come from the same snapshot as the sensor readings.
If a warning says some scores may be incomplete, inspect
`client.inspect_transform(score.name)` before interpreting additions or
removals. Comparison uses what is stored immediately. See
[comparison frames](../reference/client/transforms.md#comparison-frames).

## Isolate a failing window

Try passing the text `"two"` where NumPy expects an integer. Python
reports the original error inside `calculate`, with a note naming the
transform, scope, first failing anchor in UTC and an exact range to copy.

```python
try:
    client.simulate(score, scope=building, ranges=day,
                    parameters={"components": "two"})
except TypeError as error:
    print(error.__notes__[-1])
```
```text
Transform 'building-pca-score', scope 'urn:building-pca:hq', window 2025-10-01T00:00:00.000000000+00:00 UTC. Rerun with ranges=[(1759276800000000000, 1759276800000000001)].
```

No later windows run and no partial frames are returned. Correct the
parameter and rerun just the anchor from the note.

```python
one = [(1759276800000000000, 1759276800000000001)]
fixed = client.simulate(score, scope=building, ranges=one,
                        parameters={"components": 2})
assert fixed["score"].equals(local["score"].head(1))
```

The one-nanosecond interval still reads the full 30 days. On a live
server, another call can see new corrections. For an exact replay after
inputs change, keep the original input frames and rerun offline.

## Preview and deploy the chosen model

Move a notebook class to a top-level definition in a Python file. Put
the chosen parameters on the instance. Simulation overrides are never
saved. The example keeps two components on `score` in `declarations.py`.

```python
report = client.preview(score)[0]
print(report["warnings"])
for instance in report["instances"]:
    print(instance["scope"], instance.get("work"))
aq.shutdown()
scratch.cleanup()
```

For a real installation, list the chosen instance in your server's
`acquirium.toml` alongside the other transforms you want to keep
(a reload removes transforms omitted from the configuration):

```toml
[[transforms]]
spec = "declarations.py:transforms"
```

Run `acquirium reload --dry-run` against that server to review bindings,
retractions, and potential downstream work, then run `acquirium reload` to
install the configured plan. Agreement over a day does not change how
deployment checks code identity.

| Operation | Which calculation runs? | Published effect |
| --- | --- | --- |
| `PCAScore.simulate` or `client.simulate` | Proposed class in your process | None |
| `client.preview` or `acquirium reload --dry-run` | No calculation | None |
| `acquirium reload` | Configured calculations affected by the change | Installs the plan and updates affected results |
| `client.recompute` | Installed calculation for the selected history | Replaces results and can update downstream transforms |

See [installing and repairing transforms](check-deploy-transforms.md) for
progress and recovery after deployment.

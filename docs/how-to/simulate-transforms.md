---
title: Try a transform before deployment
---

A building’s power meter normally tracks its flow meter. At noon on October 1
the two diverge. Would a simpler model still detect the problem without
raising a false alarm that morning?

You can try both models without changing the deployed calculation.

- **`MyTransform.simulate(...)`** runs a `Transform` class on a local pandas or
  Polars DataFrame. You can start here without a server.
- **`client.simulate(...)`** runs a transform instance against readings stored
  on an Acquirium server. Add `compare=True` to see the trial and stored
  results side by side.

Activate the [checkout environment](../getting-started.md#install). From
`examples/building_pca`, run the Python blocks in order in one session.

## Try a class on a local DataFrame

Start with the example's [PCA class](https://github.com/DataDrivenCPS/acquirium/blob/main/examples/building_pca/declarations.py)
(`PCAScore`). It uses principal component analysis (PCA) to learn how four
sensors vary together over 30 days. A higher score means the readings in
the last hour were harder to reconstruct. Start with two components.

```python
import polars as pl
from declarations import PCAScore
from readings import readings

# `times` is UTC nanoseconds; `signals` maps each sensor name to its values.
times, signals = readings()
df = pl.DataFrame(signals)
df = df.with_columns(pl.Series("time", times))

# Only score October 1; each window still reads the prior 30 days from `df`.
day = [("2025-10-01", "2025-10-02")]
local = PCAScore.simulate(
    inputs={"sensors": df},
    parameters={"components": 2},
    ranges=day,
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

Use the units the calculation expects. See
[offline simulation](../reference/transforms/transform-class.md#offline-simulation)
for pandas `DatetimeIndex`, long frames, and `{stream: frame}` mappings.

## Try an instance on stored readings

The sample building has one installed calculation named `building-pca-score`.
Use the setup below to create it, or connect to a server that already has
the sample data and calculation.

::::{dropdown} Set up a temporary server with the building data
This step loads the sample readings and installs the two-component model.
The simulations that follow only read from the server.

```python
import json
from pathlib import Path
import tempfile

import acquirium as aq
from declarations import SOURCE

scratch = tempfile.TemporaryDirectory()
config = Path(scratch.name) / "acquirium.toml"
spec = str(Path("declarations.py").resolve()) + ":transforms"
config.write_text(f"[[transforms]]\nspec = {json.dumps(spec)}\n")
client = aq.init(config, data_dir=scratch.name, exact_only=True)

# Link each sensor column to its measurement in the building model.
streams = []
for name in signals:
    streams.append({
        "source_id": SOURCE,
        "stream_name": name,
        "property_uri": f"urn:building-pca:{name}",
        "data_source": SOURCE,
    })
client.register_streams(streams)
client.insert_graph_file("metadata.ttl", source_id="building-pca-layout")

# Each stream takes a list of (time, value) pairs.
batch = {}
for name in signals:
    batch[name] = df.select("time", name).rows()

write = client.insert_timeseries_batch(SOURCE, batch)
client.wait(write, built=True, timeout=120)
```
::::

`score` binds the PCA class to the building’s sensors. A scope identifies
one building. Check which buildings have all the required inputs.

```python
from declarations import score

buildings = client.scopes(score, ready_only=True)
print(buildings)
```

```text
['urn:building-pca:hq']
```

Run the same day on stored readings. Acquirium fetches the history for
each hour and runs the calculation in your Python process.

```python
building = buildings[0]
trial = client.simulate(score, scope=building, ranges=day)
print(trial["score"].head(3))
```

All 24 hourly scores match the local results.

## Compare with an installed calculation

Try one component instead of two. `compare=True` pairs the trial with the
installed scores for the same building and hour. The override lasts for
one call.

```python
trial = client.simulate(
    score,
    scope=building,
    ranges=day,
    parameters={"components": 1},
    compare=True,
)
changes = trial["score"]
print(changes.filter(pl.col("status") != "unchanged"))
```

| October 1 (UTC) | Stored, 2 components | Trial, 1 component |
| --- | ---: | ---: |
| 00:00, before the fault | 0.01 | 1.19 |
| 13:00, after the fault | 1.57 | 1.99 |

Both models cross the alarm threshold of `1.0` at 13:00. Only the simpler
model raises a false alarm at midnight. Keep the two-component model. See
[comparison frames](../reference/client/transforms.md#comparison-frames) for
all columns and status values.

## Isolate a failing window

If `calculate` raises an error during simulation, execution stops immediately
and attaches a note naming the transform, scope, UTC timestamp, and a
single-window `ranges` argument you can copy to replay just that window:

```python
try:
    client.simulate(score, scope=building, ranges=day, parameters={"components": "two"})
except TypeError as error:
    print(error.__notes__[-1])
```
```text
Transform 'building-pca-score', scope 'urn:building-pca:hq', window 2025-10-01T00:00:00.000000000+00:00 UTC. Rerun with ranges=[(1759276800000000000, 1759276800000000001)].
```

Use the correct parameter and try just the midnight score. This model runs
hourly, so the range from midnight up to 01:00 selects one score. It still
receives 30 days of history.

```python
first_hour = [("2025-10-01T00:00:00Z", "2025-10-01T01:00:00Z")]
fixed = client.simulate(
    score, scope=building, ranges=first_hour, parameters={"components": 2},
)
```

## Preview and deploy

Check what installing `score` would change. The temporary server already
has this two-component model, so the preview reports no work.

```python
report = client.preview(score)[0]
for instance in report["instances"]:
    work = instance["work"]
    print(instance["scope"], work["change"], work["windows"])
```

```text
urn:building-pca:hq unchanged 0
```

If you used the temporary server, clean it up now.

```python
aq.shutdown()
scratch.cleanup()
```

For a persistent deployment, add this entry to the server configuration
beside `declarations.py`.

```toml
[[transforms]]
spec = "declarations.py:transforms"
```

Run `acquirium reload --dry-run` to inspect bindings, retractions, and
potential downstream work, then `acquirium reload` to install it.

| Operation | Which calculation runs? | Published effect |
| --- | --- | --- |
| `PCAScore.simulate` or `client.simulate` | Proposed class in your process | None |
| `client.preview` or `acquirium reload --dry-run` | None | None |
| `acquirium reload` | Configured transforms affected by edits | Installs plan and updates affected outputs |
| `client.recompute` | Installed transform on selected history | Replaces outputs and updates downstream readers |

See [Install, inspect, and repair transforms](check-deploy-transforms.md) for
monitoring progress and recovering from failures.

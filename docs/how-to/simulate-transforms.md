---
title: Try a transform before deployment
---

Before deploying a change to a calculation, you can test it in Python without
installing anything or writing results to the server:

- **`MyTransform.simulate(...)`** runs a `Transform` class on a local pandas or
  Polars DataFrame—no server, graph, or instance declaration required.
- **`client.simulate(...)`** runs a transform instance against readings stored
  on an Acquirium server, and with `compare=True` diffs its output against the
  currently installed transform.

The snippets below run from `examples/building_pca` in a checkout (with the
[checkout environment](../getting-started.md#install) active).

## Try a class on a local DataFrame

Start with the example's [PCA class](https://github.com/DataDrivenCPS/acquirium/blob/main/examples/building_pca/declarations.py)
(`PCAScore` fits PCA on the preceding 30 days and scores each hour). Load the
synthetic sensor arrays into a wide Polars DataFrame with a `time` column and
one column per sensor, then score October 1:

```python
import polars as pl
from declarations import PCAScore
from readings import readings

# `times` is UTC nanoseconds; `signals` maps each sensor name to its values.
times, signals = readings()
df = pl.DataFrame(signals).with_columns(pl.Series("time", times))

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

When your readings and plant model live on a server, pass a bound transform
instance (here `score` from `declarations.py`) to `client.scopes` and
`client.simulate`. Only your local Python process runs `calculate`:

```python
# Find the scope URIs whose inputs are ready on the server.
building = client.scopes(score, ready_only=True)[0]

# Run the proposed instance against stored readings for October 1.
trial = client.simulate(score, scope=building, ranges=day)

# Try different parameter values without changing the server.
for k in (1, 2, 3):
    result = client.simulate(
        score, scope=building, ranges=day, parameters={"components": k},
    )
    print(building, k, result["score"]["value"].mean())
```

Parameter overrides apply only to that `simulate` call.

::::{dropdown} Setup: load `examples/building_pca` into a disposable local server
Run this block between the two snippets above if you do not already have a
server loaded with `examples/building_pca`:

```python
from pathlib import Path
import tempfile
import acquirium as aq
from declarations import SOURCE, score

scratch = tempfile.TemporaryDirectory()
config = Path(scratch.name) / "acquirium.toml"
config.write_text(f'[[transforms]]\nspec = "{Path("declarations.py").resolve()}:transforms"\n')

client = aq.init(config, data_dir=scratch.name, exact_only=True)
streams = [
    {
        "source_id": SOURCE,
        "stream_name": name,
        "property_uri": f"urn:building-pca:{name}",
        "data_source": SOURCE,
    }
    for name in signals
]
client.register_streams(streams)
client.insert_graph_file("metadata.ttl", source_id="building-pca-layout")

batch = {name: list(zip(times.tolist(), values.tolist())) for name, values in signals.items()}
client.wait(client.insert_timeseries_batch(SOURCE, batch), built=True, timeout=120)
```

Call `aq.shutdown()` and `scratch.cleanup()` when finished.
::::

## Compare with an installed calculation

Pass `compare=True` to compare your trial against the installed transform with
the same name and scope (or pass `compare="installed-name"` for a differently
named transform):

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

With an alarm threshold of `1.0`, switching to 1 component would trigger a
false alarm at midnight. A trial changes nothing on the server; see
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

Fix the parameter and replay just that window (it still receives its full
30-day lookback):

```python
one_window = [(1759276800000000000, 1759276800000000001)]
fixed = client.simulate(score, scope=building, ranges=one_window, parameters={"components": 2})
```

## Preview and deploy

Once you are happy with the calculation, put the class and chosen instance at
the top level of a `.py` file, list it in `acquirium.toml`, and preview or
reload:

```python
report = client.preview(score)[0]
print(report["warnings"])
for instance in report["instances"]:
    print(instance["scope"], instance.get("work"))
```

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

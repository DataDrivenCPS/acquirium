---
title: Install, inspect, and repair transforms
---

This guide uses the sine-wave server and `examples/transformation/wave_calculations.py`
from [Write a soft sensor](write-soft-sensors.md). Run commands from the
repository root.

## Preview a change

In `examples/transformation/wave_calculations.py`, change `BucketMean` to
calculate a four-second average every two seconds:

```diff
-    window = aq.FixedBucket("4s")
+    window = aq.Rolling(lookback="4s", step="2s")
```

```text
Sine wave ──► wave-mean ──► high-mean
              REBUILD       ONLY IF INPUTS CHANGE
```

Save the file and preview the full configuration before installing it:

```sh
uv run --locked acquirium reload --config examples/transformation/acquirium.toml --dry-run
```

```text
Deployment preview
  1 redefined · 1 potentially affected downstream

Summary
  Direct               1 transform, 1 instance: ≤ 4 windows, ≤ 8 input rows
  Retract              1 range in 1 instance, 2 stored output rows
  Potential            1 transform, 1 instance: ≤ 2 windows, ≤ 2 input rows
  Earliest             2026-12-17 09:00:00

Direct
  wave-mean            redefined · ≤ 4 windows · ≤ 8 input rows
                       calculates 1 range from 2026-12-17 09:00:02; retracts 1 range from 2026-12-17 09:00:00 (2 stored rows)
                       1 output stream (mean)
                       Function changed: wave_calculations.py → BucketMean
                       Window: FixedBucket(4s) → Rolling(lookback=4s, step=2s)
                       Inputs changed

Potential downstream work: only where what it reads changes
  high-mean            1 instance via wave-mean · ≤ 2 windows
                       1 range from 2026-12-17 09:00:00

Warnings
  high-mean: an input may get output where none is stored now, so it may evaluate windows these
    counts do not include.
```

- **Direct** shows what `wave-mean` recalculates and retracts (old fixed buckets
  that do not align with the new rolling grid).
- **Potential** includes `high-mean`, which recalculates only where its inputs
  change. Add `--verbose` for per-instance ranges or `--json` for the raw report.

### Preview proposed transforms from Python

Start a fresh Python session from the repository root so it imports your edits:

```python
import acquirium as aq
from examples.transformation.wave_calculations import transforms

client = aq.Acquirium(server_url="127.0.0.1", server_port=8000)
for report in client.preview(*transforms):
    print(report["name"], report["warnings"])
    for instance in report["instances"]:
        print(" ", instance["scope"], instance["status"], instance.get("work"))
```

Check `status` (`ready`, `waiting` for missing streams, or `ambiguous` if a
single-stream input matched multiple streams) before inspecting `work`. See
[preview fields](../reference/transforms/deploying.md#previewing-a-change) for
the full schema, or use [simulation](simulate-transforms.md) with `compare=True`
to compare output values.

## Install and inspect status

```sh
uv run --locked acquirium reload --config examples/transformation/acquirium.toml
```
```text
wave-mean: bindings changed
Installed at epoch 26, builds continue in the background.
```

Inspect the installed transform in Python or from the CLI:

```python
state = client.inspect_transform("wave-mean")["transform"]
print(state["status"], state["error"], state["warnings"])
```
```text
active None []
```

```sh
uv run --locked acquirium transform list --config examples/transformation/acquirium.toml
```
```text
Transform  Instances  Current  Activating  Building  Held  Stale  Failed  Paused  Unmatched  Ambiguous  Pending
high-mean          1        1           0         0     0      0       0       0          0          0        0
wave-mean          1        1           0         0     0      0       0       0          0          0        0
```

To follow a longer backfill, add `--watch` (with optional `-n SECONDS`):

```sh
uv run --locked acquirium transform inspect wave-mean --watch --config examples/transformation/acquirium.toml
```
```text
Acquirium — Transform status                         Refreshing every 2s

Transform  Scope                  Status       Active  Next window          Progress
wave-mean  urn:example:sine-wave  Backfilling  all     2026-12-17 09:00:12  0s ago

1 backfilling

Ctrl+C to exit
```

Ctrl+C exits only the viewer. See
[Watching progress](../reference/server/cli.md#watching-progress) and
[installation outcomes](../reference/transforms/deploying.md#installation-outcomes).

## Change a calculation

Editing a file leaves running calculations untouched until `acquirium reload`.
Acquirium tracks only the definitions each transform uses (see
[What a calculation is](../reference/transforms/transform-class.md#what-a-calculation-is)):

| Edit in `wave_calculations.py` | What reload does |
| --- | --- |
| Change `BucketMean.window` | Rebuilds `wave-mean`; checks `high-mean` where inputs change. |
| [Raise the `high-mean` limit](write-soft-sensors.md#set-parameters-by-scope) | Rebuilds only `high-mean`. |
| Edit a helper used by both | Rebuilds both. |
| Change comments or formatting | Keeps both results. |

## Recover from a failed calculation

Save a buggy transform as `examples/transformation/ratio.py`—it divides by each
reading, and the sine wave passes through zero:

```python
import acquirium as aq


class Ratio(aq.Transform):
    inputs = ("wave",)
    outputs = {"ratio": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        return {"ratio": 1 / inputs["wave"]["value"][0]}


wave = aq.Query().measurement(alias="wave", uri="urn:example:sine-wave")
wave_ratio = Ratio(name="wave-ratio", for_each=wave, inputs={"wave": wave})
```

Add it to `examples/transformation/acquirium.toml` and reload:

```toml
[[transforms]]
spec = "ratio.py:wave_ratio"
```

```sh
uv run --locked acquirium reload --config examples/transformation/acquirium.toml
uv run --locked acquirium transform list --config examples/transformation/acquirium.toml
```

Once a zero reading arrives, `Failed` becomes `1` for `wave-ratio`. Run
`acquirium transform inspect wave-ratio --status failed` to see the traceback
and affected scope. Acquirium retains the last successful outputs, marks the
transform `failed` with `stale=True`, and holds downstream readers (`held`),
while raw writes and independent transforms keep running.

To recover, fix `calculate` in `examples/transformation/ratio.py` and reload:

```python
    def calculate(self, inputs, context):
        value = inputs["wave"]["value"][0]
        return {"ratio": None if abs(value) < 1e-9 else 1 / value}
```

```sh
uv run --locked acquirium reload --config examples/transformation/acquirium.toml
```

```python
print(client.inspect_transform("wave-ratio")["transform"]["status"])  # 'active'
```

Acquirium recomputes the failed branch including changes received while
blocked, and clears the failure status. If the cause was external (such as a
missing package), fix the environment and call `client.retry_engine()`. Failure
status and retained results survive a server restart.

## Recompute history

Use recomputation when something outside Acquirium changes (such as an external
calibration file) and you want to rerun an installed transform without editing
its code. Preview the work first with `--dry-run`:

```sh
uv run --locked acquirium transform recompute wave-mean \
    --scope urn:example:sine-wave --dry-run \
    --config examples/transformation/acquirium.toml
```
```text
Recompute wave-mean
  Ranges               all history

Summary
  Direct               1 transform, 1 instance: ≤ 5 windows, ≤ 13 input rows
  Potential            1 transform, 1 instance: ≤ 5 windows, ≤ 5 input rows
  Earliest             2026-12-17 09:00:02

Direct
  wave-mean            recomputed · ≤ 5 windows · ≤ 13 input rows
                       calculates 1 range from 2026-12-17 09:00:02, replacing ≤ 5 stored rows
                       1 output stream (mean)

Potential downstream work: only where what it reads changes
  high-mean            1 instance via wave-mean · ≤ 5 windows
                       1 range from 2026-12-17 09:00:02
```

Pass `--range START END` (half-open `[START, END)`, or `-` for an open end) to
limit the time period, `--yes` to skip confirmation, and `--wait` to wait for
completion.

### Confirm and reconnect from Python

Pass the preview's `expect` token and a unique `request_id` so the server can
verify the selection and let you reconnect after a timeout or disconnect:

```python
name = "wave-mean"
scopes = ["urn:example:sine-wave"]
preview = client.preview_recompute(name, scopes=scopes)
print(preview["windows"], preview["potential_windows"])

request_id = "wave-mean-rerun-1"
job = client.recompute(name, scopes=scopes, expect=preview["expect"], request_id=request_id)
print(job.wait(timeout=60))
```

Reconnect later from Python with `client.recomputation(request_id).status()`,
or from the CLI with `acquirium transform recompute-status wave-mean-rerun-1`.
See [Recover a calculation](../reference/client/transforms.md#recover-a-calculation)
for error types (`RecomputeSelectionMismatch`, `RecomputationFailed`) and
clipped or skipped scopes.

| To | Use |
| --- | --- |
| Recalculate after a code or configuration change | `acquirium reload` |
| Retry a failed calculation after fixing its cause | `client.retry_engine()` |
| Evaluate chosen windows again with unchanged inputs | `acquirium transform recompute` |
| Pause evaluation while keeping incoming writes | `acquirium transform pause` |
| Preview any of these first | `reload --dry-run`, `transform recompute --dry-run` |

## Pause a transform

Pause a transform while working on its inputs or to defer an expensive
calculation. In-flight evaluations finish first when `--wait` / `wait=True` is
set; incoming writes continue and the transform catches up on `resume`:

```sh
uv run --locked acquirium transform pause high-mean --wait --config examples/transformation/acquirium.toml
# ... maintenance ...
uv run --locked acquirium transform resume high-mean --config examples/transformation/acquirium.toml
```
```text
high-mean: paused since epoch 40
high-mean: running
```

In Python: `client.pause("high-mean", wait=True)` and `client.resume("high-mean")`.
The pause covers every scope of `high-mean`, holds downstream readers (`Waiting
on paused: high-mean`), and survives restarts and reloads until you resume it or
remove the transform. Watch catch-up with `acquirium transform list --watch`.

## Remove a transform

Delete its `[[transforms]]` entry from `acquirium.toml` and run
`acquirium reload`. Current outputs are retracted while earlier snapshots keep
their history. If another listed transform still reads it, reload refuses and
names the reader so you can remove both together.

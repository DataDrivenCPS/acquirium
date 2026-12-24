---
title: Install, inspect, and repair transforms
---

This guide uses the sine-wave server and `wave_calculations.py` from
[Write a soft sensor](write-soft-sensors.md).

## Preview a change

In `wave_calculations.py`, change `BucketMean` to calculate a four-second
average every two seconds.

```diff
-    window = aq.FixedBucket("4s")
+    window = aq.Rolling(lookback="4s", step="2s")
```

```text
Sine wave ──► wave-mean ──► high-mean
              REBUILD       ONLY IF INPUTS CHANGE
```

Save the file on the server. Preview the full configuration before installing it.

```sh
acquirium reload --dry-run
```

- **Direct** shows how much history `wave-mean` would recalculate.
- **Potential** includes `high-mean`. It recalculates only where the values it reads change.
- Add `--verbose` to see the time ranges for each instance.

### Check just the proposed transforms in Python

Start a fresh Python session so it imports your edits.

```python
import acquirium as aq
from wave_calculations import transforms

client = aq.Acquirium(server_url="127.0.0.1", server_port=8000)
for report in client.preview(*transforms):
    print(report["name"], report["warnings"])
    for instance in report["instances"]:
        print(" ", instance["scope"], instance["status"], instance.get("work"))
```

Check each instance's `status` before reading its `work`.

| Status or field | What to check |
| --- | --- |
| `waiting` | No stream matches an input. Check the query and whether the driver has registered its streams. |
| `ambiguous` | Several streams match. Narrow the query or declare the label in `collection_inputs` before reloading. |
| `work` | Expect `redefined` and `window_changed` for `wave-mean`. Check the ranges and estimated counts. |
| `affected_by` | Look for `wave-mean` on `high-mean`. Its `may_change` flag means the downstream work is possible. |

See the [preview fields](../reference/transforms/deploying.md#previewing-a-change)
for details. To compare actual values, use [simulation](simulate-transforms.md)
with `compare=True`.

### Read the CLI report

After about 40 minutes of driver data, the preview might look like this.

```text
Deployment preview
  1 redefined · 1 potentially affected downstream

Summary
  Direct               1 transform, 1 instance: ≤ 1,260 windows, ≤ 25,200 input rows
  Potential            1 transform, 1 instance: ≤ 630 windows, ≤ 630 input rows
  Earliest             2026-12-17 09:00

Direct
  wave-mean            redefined · ≤ 1,260 windows · ≤ 25,200 input rows
                       calculates 1 range from 2026-12-17 09:00, replacing ≤ 630 stored rows
                       1 output stream (mean)
                       Window: FixedBucket(4s) → Rolling(lookback=4s, step=2s)

Potential downstream work: only where what it reads changes
  high-mean            1 instance via wave-mean · ≤ 630 windows
                       1 range from 2026-12-17 09:00

Warnings
  high-mean: an input may get output where none is stored now, so it may evaluate windows these
    counts do not include.
```

The new window produces averages at timestamps that had no results before.
The warning means the estimate for `high-mean` may miss those extra inputs.
Use `--json` for the full report.

## Install and check status

```sh
acquirium reload --config examples/transformation/acquirium.toml
```

```python
state = client.inspect_transform("wave-mean")["transform"]
state["status"], state["error"], state["warnings"]
```
```text
('active', None, [])
```

`state["instances"]` lists what is running: for each scope, the streams each
input matched and the stream each output is written to. Check [installation outcomes](../reference/transforms/deploying.md#installation-outcomes)
before assuming every actor started or every calculation finished.

You can also inspect an installed transform from the command line.

```sh
acquirium transform list
acquirium transform inspect wave-mean --json
```

To follow a long backfill, add `--watch`. Use `-n 10` or `--interval 10` to
wait ten seconds between refreshes. By default, every two seconds it shows each
instance's status, the first window it has not built yet, and when the viewer
last saw that move on:

```sh
acquirium transform inspect wave-mean --watch
```
```text
Acquirium — Transform status          Refreshing every 2s

Transform  Scope                  Status       Next window          Progress
wave-mean  urn:example:sine-wave  Backfilling  2026-12-17 09:31:12  0s ago

1 backfilling

Ctrl+C to exit
```

Ctrl+C stops only the viewer. See [Watching progress](../reference/server/cli.md#watching-progress).

## Change a calculation

Editing a file leaves running calculations alone until reload. Check your
edits with `acquirium reload --dry-run` before installing.

| Edit in `wave_calculations.py` | What reload does |
| --- | --- |
| Change the averaging window | Rebuilds `wave-mean`. Checks `high-mean` where its inputs change. |
| [Raise the alarm limit](write-soft-sensors.md) | Rebuilds only `high-mean`. |
| Edit a helper used by both transforms | Rebuilds both. |
| Change comments or formatting | Keeps both results. |

The report names changed functions under **Function changed**. It also
shows changes to the worker runtime or libraries a calculation uses.

If you choose a helper dynamically with `getattr(helpers, name)`, look for
**Tracked whole**. Any edit to that module can trigger a rebuild.
Use explicit imports because Acquirium cannot capture a computed module name.

See [which edits trigger calculation](../reference/transforms/deploying.md#which-edits-trigger-calculation)
and [how Acquirium tracks definitions](../reference/transforms/transform-class.md#what-a-calculation-is).

## Recover from a failed calculation

Here is a transform with a bug, saved as `examples/transformation/ratio.py`. It
divides by each reading, and the sine wave passes through zero:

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

List it in `acquirium.toml` and reload:

```toml
[[transforms]]
spec = "ratio.py:wave_ratio"
```

```sh
acquirium reload --config examples/transformation/acquirium.toml
acquirium transform list
```

Check the Failed column for `wave-ratio`. A zero reading causes
`ZeroDivisionError`. Use `acquirium transform inspect wave-ratio --status failed`
to find the affected scope. Acquirium keeps the last successful results and
marks the transform `failed` with `stale=True`. Its readers keep their
results and report `held`. A first failure has no earlier results to retain.

Raw readings and unrelated transforms continue updating. A published receipt confirms
that the write was committed; check transform status to see whether a calculation is
current.

To recover, edit `calculate` in `ratio.py`:

```python
    def calculate(self, inputs, context):
        value = inputs["wave"]["value"][0]
        return {"ratio": None if abs(value) < 1e-9 else 1 / value}
```

Reload; it captures the edited file:

```sh
acquirium reload --config examples/transformation/acquirium.toml
```

A moment later the transform is running:

```python
client.inspect_transform("wave-ratio")["transform"]["status"]
```
```text
'active'
```

Acquirium recomputes the failed branch from current inputs, including corrections
and deletions received while it was blocked. Recovered results and downstream
updates become visible together. Their failure status clears.

When the cause is outside the code, such as a missing package, fix that and call
`client.retry_engine()`. This requests another attempt without requiring a new
reading. A change to a failed instance's inputs also triggers another attempt.
Failure status and retained results survive a server restart.

## Recompute history

Use recomputation when an external input changes outside Acquirium, such
as a calibration file on disk. A reload already handles edits to the
transform itself. A [simulation](simulate-transforms.md) lets you try a
new setting locally.

```text
Sensor history ──► Proposed calculation ──► Local comparison
                   simulate                 No writes

Sensor history ──► Installed calculation ──► Published scores ──► Readers
                   recompute                                    If scores change
```

To rerun the installed calculation for one building on October 1, preview
the work first. This example uses the hourly scores in `examples/building_pca`.
Point the CLI at the example server with `--server-url` if needed.

```sh
acquirium transform recompute building-pca-score \
    --scope urn:building-pca:hq --range 2025-10-01 2025-10-02 --dry-run
```

```text
Direct
  building-pca-score   recomputed · ≤ 24 windows · ≤ 11,892 input rows
                       calculates 1 range from 2025-10-01, replacing ≤ 24 stored rows
                       1 output stream (score)
```

Replace `--dry-run` with `--wait` to review the estimate, confirm and wait.
Each hourly score still reads its full 30-day window. Downstream transforms
run separately where published scores change.

| Option | Selection |
| --- | --- |
| `--scope URI` | One instance. Repeat for several. Omit for all instances. |
| `--range START END` | Include the start and exclude the end. Repeat for several periods. Use `-` for an open end. Omit for all history. |
| `--verbose` | Show effective ranges for each instance. |
| `--yes` | Skip the confirmation prompt. |

### Confirm from Python

Use the same selection for preview and submission. An empty list is invalid.
Review the direct and potential downstream window counts before continuing.

```python
name = "building-pca-score"
scopes = ["urn:building-pca:hq"]
day = [("2025-10-01", "2025-10-02")]
preview = client.preview_recompute(name, scopes=scopes, ranges=day)
print(preview["windows"], preview["potential_windows"])
```

Save a unique request ID before submitting. Use a new ID for each new run.

```python
request_id = "hq-oct-1-run-1"
job = client.recompute(name, scopes=scopes, ranges=day,
                       expect=preview["expect"], request_id=request_id)
print(job.wait(timeout=60))
```

A confirmation covers the selection and the installed plan. If the plan
changes, review a fresh preview. A replacement under the same name also
requires a new preview.

### Reconnect after an interruption

The server keeps running the job after a timeout or disconnect. After a
restart, check the same request before deciding whether to retry.

```python
print(client.recomputation(request_id).status())
```

From the CLI, run `acquirium transform recompute-status hq-oct-1-run-1`.
For a resend, reuse the ID and selection. A later plan change can invalidate
the original confirmation even when the server accepted the first request.

### Read the result

| Outcome | What it means |
| --- | --- |
| Selection mismatch | `RecomputeSelectionMismatch` rejects changes to the name, scopes or ranges. Reordering scopes or merging touching ranges is fine. Without `expect`, the submitted selection runs directly. |
| Plan changed | The CLI asks again with updated counts. A removed or replaced target stops the request. |
| Skipped | Activity bounds clip each range. A scope outside its active period or already failed has a reason in the report. |
| Blocked by failure | `RecomputationFailed` includes the ID and progress. Fix the cause and call `client.retry_engine()`. A failed instance selected alone requires a retry. |
| Superseded | A reload removed or redefined a scope, or narrowed its active period. The report separates excluded windows from completed work. |
| Complete | Requested windows have been evaluated and published, even if values stayed the same. Check downstream work with `acquirium transform list`. |

A timeout raises `RecomputationTimeout`. Ctrl+C also ends only the wait.
The evaluated count is exact. Remaining windows are an estimate. Windows
already due for backfill run once. A calculation that reads its own output
may continue past the requested period.

| To | Use |
| --- | --- |
| Recalculate after a code or configuration change | `acquirium reload` (automatic) |
| Try a failed calculation again after fixing its cause | `client.retry_engine()` |
| Evaluate chosen windows again with unchanged inputs | `acquirium transform recompute` |
| Stop a transform's evaluation for a while, keeping its writes | `acquirium transform pause` |
| See what any of these would do | `reload --dry-run`, `transform recompute --dry-run` |

## Pause a transform

Pause a transform while you work on what it reads, or to keep an expensive
calculation from running during a busy period:

```bash
acquirium transform pause PCAScore --wait
# ... maintenance ...
acquirium transform resume PCAScore
```

```python
client.pause("PCAScore", wait=True)
client.resume("PCAScore")
```

A pause covers every scope of the transform. It returns once the pause is
stored: from then on no new evaluation of the transform starts. Calculations
already running finish and publish first; until they have, the transform is
`pausing`, and `--wait` waits for `paused`. Writes are still accepted. The
transform's scopes fall behind as readings arrive, corrections included, and
transforms reading it wait behind it: `acquirium transform list` shows the
transform `paused` and the readers `Waiting on paused: PCAScore`, apart from
any failure. Nothing is retracted or rebuilt while paused, and recomputations
that include it wait; their status reports its scopes `paused`.

Installation returns before historical completion. An explicit [deployment wait](observe.md) reports a blocking pause.

The pause is kept across server restarts and reloads, and when a reload
redefines the transform, changes its bindings or adds scopes: the changes
are evaluated after the resume. Removing the transform from the
configuration ends its pause; installed again later, it starts running.

`resume` returns at once. The transform then catches up on every window the
writes made while paused touched, once each, and its readers after it;
follow it with `acquirium transform list --watch`. A long pause holds the
history its catch-up needs, so storage grows with the writes made during it.

## Remove a transform

Delete its `[[transforms]]` entry and reload. The transform's current results are
retracted; earlier snapshots keep their history. A transform that another listed
transform still reads cannot be removed alone: the reload fails and names it, so
remove both entries together.

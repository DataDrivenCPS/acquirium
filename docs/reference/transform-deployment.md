---
title: Deploying transforms
---

## Preview changes

After editing a file on the server, preview the **whole configuration**
against the running server.

```sh
acquirium reload --dry-run
```

Add `--verbose` to see each instance and time range, or `--json` for the
full report. A preview imports your Python modules, so keep imports free
of side effects. It installs nothing and never calls `calculate`.

### Which edits trigger calculation?

Suppose three transforms share one Python file.

```text
Raw temperature ──► Filter ──► Hourly average

Raw humidity ─────────────────► Daily maximum
```

You edit one line in `Filter` to reject temperatures above 45°C.

```diff
-    return readings.filter(readings <= 50)
+    return readings.filter(readings <= 45)
```

On reload, Acquirium follows the dependencies.

```text
Raw temperature ──► Filter ──► Hourly average
                    REBUILD    ONLY IF INPUTS CHANGE

Raw humidity ─────────────────► Daily maximum
                               UNCHANGED
```

In the preview, `Filter` appears under **Direct**. The hourly average
appears under **Potential** because only hours that lose readings need
a new average. The daily maximum keeps its history.

Acquirium follows the definitions each transform uses, including imported
helpers. Comments and formatting don't trigger a rebuild. Rewriting an
expression can, even if it produces the same values.

If Python chooses a helper by name at runtime, Acquirium may track the
entire module. The preview explains when this happens.

### Preview a change to the start date

Suppose `PCAScore` produces one score per hour for Engineering Hall.
You only want scores from 2025 onward. Edit the start date in the
transform declaration.

```diff
-    active_from="2024-01-01T00:00:00Z",
+    active_from="2025-01-01T00:00:00Z",
```

Check which results would disappear before deploying.

```sh
acquirium reload --dry-run --verbose
```

```text
  PCAScore / Engineering Hall  (rebound)
    active_from          2024-01-01 → 2025-01-01
    Retract              2024-01-01 – 2025-01-01
    Existing output rows 8,784
```

Here the server has a score for every hour of 2024. Reloading would
retract **8,784 scores** (366 days × 24 hours). The score at midnight
UTC on January 1, 2025 stays. The raw sensor readings stay too.

### Try one transform from Python

With an existing client `acq` and a proposed transform instance `sensor`,
check how it fits alongside installed transforms.

```python
preview = acq.preview(sensor)
print(preview)
```

If an alarm reads the sensor, the preview also shows which alarm
windows might change. Iterating over `preview` returns the requested
transforms in order. Use `preview.reports` for the full set.

### After a package upgrade

Use the same installation on every worker. Restart after changing packages
and preview the first reload. Changes to Python, Polars, PyArrow, libraries
you use or Acquirium's worker code may require a one-time rebuild.

A CLI-only upgrade can reuse calculations that use only the supported
declaration classes. Other Acquirium calls and dynamic lookups also depend
on the package version. Keep imports available for previously installed code.

## Limit the active period

| Setting | Windows included |
| --- | --- |
| `active_from` | Anchor at or after the start |
| `active_until` | Anchor strictly before the end |
| `scope_active` | Override either bound for a scope URI |

Omit a bound to leave that end open. A January 2025 window can still read
December inputs even when output starts in January.

## Install a configuration

List module-level instances or lists of instances in the server configuration.

```toml
[[transforms]]
spec = "sensors.py:cleaning"

[[actors]]
spec = "training.py:trainer"
```

The preview includes proposed actor outputs when matching transform inputs.
Check removals carefully. Removing an actor deletes its checkpoint.

Run `acquirium reload` to install.

| If you see | What to do |
| --- | --- |
| A name moved to another file or target, or its original location is unknown | Check both locations. Use `acquirium reload --allow-replacement` to accept the replacements for this reload. |
| Compilation failed | Check which actor outputs remain registered before retrying. |
| Publication pending | Keep the receipt and retry after publication to apply the actor configuration. |
| Actor failed to start | Fix the reported error and reload. Installed transforms and healthy actors keep running. The CLI exits with code 1 even in JSON mode. |

## Wait for affected calculations

Reload returns once the transform plan is published and the server has
attempted to start the actors. Historical calculations may still be running.
Use `acquirium reload --wait --timeout 60` to wait up to a minute for
the affected scopes and their downstream readers. In Python, keep the
deployment returned by the original call.

```python
deployment = acq.reload()
if not deployment.installed:
    print("Retry reload after publication", deployment.receipt)
elif deployment["actors"]["failed"]:
    print("Check actor setup", deployment["actors"]["failed"])
else:
    print(deployment.wait(timeout=60))
```

The target stays fixed as new data arrives. An unchanged reload has no new
work. To wait for every scope of a particular transform at the installation
epoch, use `deployment.transforms[name].wait(timeout=60)`.
A blocked calculation returns `blocked` with the upstream causes. Removal
returns `removed`. Replacing affected scopes or restarting the server can
invalidate the target and return `superseded`. An unrelated edit leaves
the original target valid.

A timeout leaves server work running. Call `deployment.status()` to check
again or wait on the same deployment. A timeout of zero checks once.

## Recompute installed history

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
Omit both flags to get the request ID immediately after confirmation.
Use `acquirium transform recompute-status ID` to check progress later.
Each hourly score still reads its full 30-day window. Downstream transforms
run separately where published scores change.

| Option | Selection |
| --- | --- |
| `--scope URI` | One instance. Repeat for several. Omit for all instances. |
| `--range START END` | Include the start and exclude the end. Repeat for several periods. Use `-` for an open end. Omit for all history. |
| `--verbose` | Show effective ranges for each instance. |
| `--yes` | Skip the confirmation prompt. |

### Confirm from Python

Use `start` and `end` for one half-open interval or `ranges` for several.
Review the direct and potential downstream window counts before continuing.

```python
name = "building-pca-score"
scopes = ["urn:building-pca:hq"]
preview = client.preview_recompute(name, scopes=scopes, start="2025-10-01", end="2025-10-02")
print(preview)
```

Save a unique request ID before submitting. Use a new ID for each new run.

```python
request_id = "hq-oct-1-run-1"
job = preview.run(request_id=request_id)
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

## Inspect and pause calculations

`client.list_transforms()` returns a mapping from installed names to handles.
Use `handle.summary` for the counts already fetched. Printing a handle never
refreshes it. Use `handle.status()` to follow the same name after a reload,
or `handle.instances(status="failed")` for detailed bindings of failed scopes.
A deployment wait continues to follow its original installation target.

```python
handle = client.list_transforms()["score"]
print(handle.summary["instance_statuses"])
print(handle.history(limit=16))
print(handle.activity(limit=16))
```

History records plan changes. Activity records retained evaluation passes.
A missing pass note cannot establish whether a calculation succeeded.
Use the returned page boundary for the next request. Stream history shows
physical versions for that stream lifetime. Use `client.freshness(streams)`
to read event times and signed ages together. A successful poll can still
return old readings.

`client.pause("score")` waits for the pause to apply. Work already running
can still publish. Pass `wait=True` to wait until quiescent, or a nonnegative
number of seconds to bound that additional wait. A pause covers every scope,
survives reload and restart, and ends on removal. Source writes continue.
`client.resume("score")` allows the backlog and dependent calculations to
catch up. Neither operation cancels a running calculation.

Use `acquirium transform list --watch` for counts and
`acquirium transform inspect score --watch` for details. Ctrl+C stops the
local viewer. The next session starts a fresh progress estimate.

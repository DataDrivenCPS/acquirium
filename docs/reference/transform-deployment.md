---
title: Deploying transforms
---

## Which edits trigger calculation?

Acquirium captures the Python file and its local helpers. Editing one
calculation can leave others in the same file unchanged. The server follows
the definitions each class uses, including imports and code that runs when
a module loads. If that dependency is unclear, it tracks the whole module.

The worker checks its Python version, Polars, PyArrow, relevant library versions
and installed Acquirium source code. A CLI-only upgrade can reuse a calculation
that only uses the supported declaration classes. Other package calls and
dynamic lookups also pin the Acquirium version. Use the same installation
on every worker and restart after changing installed packages. An older
captured file still needs all its imports. Preview the first reload after
upgrading because the new runtime check can require a one-time rebuild.

## Limit the active period

Set `active_from` and `active_until` on a transform to include windows whose
anchor is at or after the start and strictly before the end. Omit either
bound to leave that end open. Use `scope_active` to override individual
bounds by scope URI. Shortening the active period can retract existing
outputs. A window can still read earlier inputs needed by its calculation.

## Preview changes

Run `acquirium reload --dry-run` to see which instances gain or lose
outputs, what changed and which downstream calculations may need work.
Use `--verbose` for individual scopes and time ranges or `--json` for
the complete report. Preview loads the configured Python modules, so
keep import-time code free of side effects. It never calls `calculate`.

## Install a configuration

List module-level instances or lists of instances in the server configuration.

```toml
[[transforms]]
spec = "sensors.py:cleaning"

[[actors]]
spec = "training.py:trainer"
```

Preview includes the proposed actor outputs when resolving transform inputs.
If a name moves to another file or target, check the old and proposed locations
before accepting that reload with `acquirium reload --allow-replacement`.
The same check applies when the original location is unknown. Removing an
actor deletes its checkpoint.

Run `acquirium reload` to install. Registrations can survive a compilation
failure. If the server returns an admission receipt, retry after publication
to reconcile actors. A failed actor leaves the installed transforms and
healthy children running. Fix the reported error and run the command again.
The CLI exits with code 1 on a failed start, including in JSON mode. In
Python, check `result["actors"]["failed"]` after publication.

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

Use `acquirium transform recompute NAME --dry-run` to estimate the direct
work and possible downstream changes. Repeat `--scope URI` or
`--range START END` to select several scopes or periods. Ranges include
the start and exclude the end. Use `-` for an open end. Omitting either
selection includes all scopes or all history. An empty selection is invalid.

In Python, review the preview before submitting. Save a unique request ID
for each decision before sending it.

```python
periods = [("2025-10-01", "2025-10-02")]
preview = acq.preview_recompute("score", ranges=periods)
print(preview["windows"], preview["potential_windows"])
```

After review, confirm the exact selection.

```python
request_id = "score-october-1-repair-001"
job = acq.recompute("score", ranges=periods, expect=preview["expect"], request_id=request_id)
print(job.wait(timeout=60))
```

If the connection drops, check `acq.recomputation(request_id).status()`
or `acquirium transform recompute-status ID` before retrying. A timeout
leaves work running. Reuse the same ID and selection for the same request.
A changed plan can invalidate confirmation even after a successful admission.
Reattach by ID to check the original work. Review a fresh preview before
requesting different work.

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

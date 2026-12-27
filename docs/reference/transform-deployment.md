---
title: Deploying transforms
---

## Which edits trigger calculation?

Acquirium captures the Python file and its local helpers. Editing one
calculation can leave others in the same file unchanged. The server follows
the definitions each class uses, including imports and code that runs when
a module loads. If that dependency is unclear, it tracks the whole module.

If `helpers.py` re-exports `double` from `calibration.py`, changing
`calibration.double` rebuilds transforms that use `helpers.double`.
A method parameter or local variable named `double` does not depend on
the helper just because it has the same name.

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

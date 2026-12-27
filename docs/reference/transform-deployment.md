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

Suppose you edit `remove_outliers()` in `helpers.py`.

| Transform | How it uses the helper | What happens on reload |
| --- | --- | --- |
| `Cleaning` | Calls it directly | Recalculates its history |
| `HourlyMean` | Reads the results of `Cleaning` | May recalculate where those results change |
| `Archive` | Shares a file with `Cleaning` but uses neither calculation | Keeps its results |

Look for `Function changed: helpers.py → remove_outliers` under **Direct**.
**Potential** estimates downstream work. **Retract** counts stored results
that would disappear.

Acquirium follows the definitions each transform uses, including imported
helpers. Comments and formatting don't trigger a rebuild. Rewriting an
expression can, even if it produces the same values.

If Python chooses a helper by name at runtime, Acquirium may track the
entire module. The preview explains when this happens.

### Try one transform from Python

With an existing client `acq` and a proposed transform instance `sensor`,
check how it fits alongside installed transforms.

```python
for report in acq.preview(sensor):
    print(report["name"], report["instances"])
```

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

Omit a bound to leave that end open. Moving the start from 2024 to 2025
retracts 2024 results. A January 2025 window can still read December inputs.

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

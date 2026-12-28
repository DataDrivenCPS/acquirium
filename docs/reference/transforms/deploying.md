---
title: Installing transforms
---

[Preview your changes](#previewing-a-change) before running `acquirium reload`.

## The configuration lists the transforms

The server installs only the transforms and canonicals listed in its
configuration. Each `[[transforms]]` entry names a `path/to/module.py:name`
spec pointing to a module-level transform/canonical instance or a list of them:

```toml
[[transforms]]
spec = "wave_calculations.py:transforms"

[[transforms]]
spec = "pumps.py:pump_efficiency"
```

Relative paths resolve from the configuration file. `spec` is an entry's only
key; constants belong in the declaring Python file.

The server installs configured transforms at startup (`aq.init` waits for this
before returning). After editing configuration or captured Python files, run
`acquirium reload` (or `client.reload()`). A reload installs the listed set in
dependency order as one plan:

- Removed transforms have their current outputs retracted (historical versions
  and output ownership stay reserved).
- Unchanged transforms keep their outputs and recalculate nothing.
- Changed transforms recalculate the history of affected instances.

Invalid specs, ambiguous inputs, unlisted dependencies, cycles, or unapproved
declaration moves cause the server to reject the plan; see
[When a reload is refused](#when-a-reload-is-refused). Run
`acquirium reload --dry-run` to inspect changes and conflicts beforehand.

## Installation outcomes

| Last step reached | What remains and what to do |
| --- | --- |
| Validation refused the configuration | Fix the reported entry or declaration conflict. The previous plan remains installed. |
| Actor output registration began | Registrations may remain if compiling the plan fails. Inspect the report before retrying. |
| Plan accepted, publication pending | Keep `deployment.receipt`. Once published, repeat `reload` to reconcile actors. |
| Plan published, actor setup failed | The plan, healthy actors, and failed actor checkpoints survive. Fix the named error and retry. The CLI exits 1 even with `--wait` or `--json`. |
| Actors reconciled | Installation is complete; historical builds may still run in the background. |

```python
deployment = client.reload()
if not deployment.installed:
    print("Retry reload after publication:", deployment.receipt)
elif deployment.failed_actors:
    print("Check actor setup:", deployment.failed_actors)
else:
    print(deployment.wait(timeout=60))
```

`deployment.wait` follows [affected scopes](../../how-to/observe.md#deploy-and-follow-calculations)
at the installation epoch. At startup, `GET /startup` sets `installed` once the
attempt finishes (even on failure); check `error`, `failure`, `failed_drivers`,
and per-actor results.

Large activations exceeding Escapement's chunked backfill budget publish with
status `"backfilling"` and catch up across bounded background epochs. While a
canonical stream backfills, client `view="canonical"` reads fall back to its
prior ready stage; downstream transforms wait (`held`) rather than computing on
values about to be replaced. `client.engine_status()` reports `evaluating` and
`backfilling` progress.

## When a reload is refused

The server validates the whole configuration before changing anything and stops
at the first error, reporting the declaration, file, source line, underlying
error, input/scope (for binding errors), and remedy.

| Outcome | Means |
| --- | --- |
| `Reload rejected. Nothing was changed.` | Validation stopped before changing anything. |
| `Accepted receipt N: the transform plan awaits publication ...` | Plan accepted; actors stay as before until a retry of `reload` reconciles them after publication. |
| `Reload failed. Changes had begun when it stopped.` | Failure occurred after partial changes; the report lists what is installed now. |

Every report ends with `Installed now` (installed transforms, running and
stopped actors). The CLI prints it, `--json` returns JSON, `client.reload()`
raises `ReloadError` with `.report`, and the server log records it:

```text
Reload rejected. Nothing was changed.

[[transforms]] plant/cleaning.py:Cleaner: expected ':' (cleaning.py, line 3)

  Transform            (name unknown)
  Entry                plant/cleaning.py:Cleaner
  Config               /srv/plant/acquirium.toml
  Line                 /srv/plant/plant/cleaning.py:3: class Cleaner(Transform)
  Error                SyntaxError: expected ':' (cleaning.py, line 3)
  Remedy               fix the syntax error at the line shown

Installed now
  Transforms           clean_temperature, tank_mean
  Actors running       model_trainer
```

### Declaration conflicts

Acquirium records the file and target that installed each transform or actor.
Moving a name to another location requires approval (even if the calculation is
unchanged):

```text
Declaration conflicts

  Transform    clean_temperature
  Installed    v1/cleaning.py:cleaner
  Proposed     v2/cleaning.py:cleaner
```

Accept moves for one reload with `acquirium reload --allow-replacement` or
`client.reload(allow_replacement=True)` (existing results stay intact):

- Equivalent paths to the same file count as one location (relative to the
  configuration directory, or absolute outside it).
- Duplicate names in one configuration are always rejected; remove an entry and
  reload to free its name.
- An installation with no recorded location needs approval once.
- Same-named files in different folders can replace each other without restart;
  each loads its own sibling helpers, and rejected reloads leave running
  modules intact. Rename files that shadow installed modules.

### Startup with a refused configuration

If the server starts with an invalid or conflicting configuration, it still
starts: it recovers previously installed transforms, stops all configured
actors while keeping their checkpoints and timers, and reports the failure via
`aq.init`, `/startup`, `acquirium status`, and the server log. Fix the
configuration or pass `--allow-replacement` and run `acquirium reload` to
install and restart actors from their checkpoints. A refused reload on a running
server never stops already-running actors.

## Previewing a change

Preview the whole configuration before installing it:

```sh
acquirium reload --dry-run
```

Add `--verbose` for per-instance ranges and `--json` for the machine-readable
report. A preview imports your modules (keep imports side-effect free), installs
nothing, and never calls `calculate`. See
[What a calculation is](transform-class.md#what-a-calculation-is) for which
code edits trigger a rebuild.

```text
Deployment preview
  2 redefined · 1 rebound · 4 potentially affected downstream · 8 unchanged

Summary
  Direct               2 transforms, 3 instances: ≤ 1,488 windows, ≤ 17,856 input rows
  Retract              1 range in 1 instance, 8,784 stored output rows
  Potential            3 transforms, 4 instances: ≤ 11,722 windows, ≤ 29,570 input rows
  Earliest             2024-01-01

Direct
  Cleaning             2 instances, redefined · ≤ 1,488 windows · ≤ 17,856 input rows
                       calculates 2 ranges from 2025-01-01, replacing ≤ 1,488 stored rows
                       2 output streams (value)
                       Function changed: helpers.py → remove_outliers
  PCAScore             rebound
                       retracts 1 range from 2024-01-01 (8,784 stored rows)
                       1 output stream (value)
                       active_from: 2024-01-01 → 2025-01-01

Potential downstream work: only where what it reads changes
  FaultAlarm           1 instance via PCAScore · ≤ 10,200 windows
                       1 range from 2024-01-01
  HourlyMean           2 instances via Cleaning · ≤ 1,490 windows
                       2 ranges from 2025-01-01
  Rollup               1 instance via HourlyMean · ≤ 32 windows
                       1 range from 2025-01-01

Warnings
  FaultAlarm reads its own output: once a result changes from 2024-01-01, it carries on past the
    ranges shown until results stop changing. Where it stops is not known in advance.
  Rollup: an input may get output where none is stored now, so it may evaluate windows these counts
    do not include.
```

- **Direct** work is what the activation itself schedules (`calculate` and
  `retract`).
- **Potential downstream work** runs only where upstream results actually
  change; each reader is counted once, and direct work is not double-counted.
- Counts are UTC half-open upper bounds estimated from stored extents (empty
  windows in a range are counted but not calculated). `--verbose` adds every
  instance's ranges, `Depends on`, and `Outputs`.

### Preview from Python

`client.preview(*instances)` checks proposed instances against the installed
plan without installing anything (use [simulation](../../how-to/simulate-transforms.md)
to compare output values):

```python
import acquirium as aq
from examples.transformation.sine_threshold import high_wave

client = aq.Acquirium(server_url="127.0.0.1", server_port=8000)
preview = client.preview(high_wave)
print(preview)
```

The summary includes downstream readers. Iterate over `preview` for the
requested declarations in order. Use `preview.reports` for every report,
including readers affected by the proposed change.

A bound instance carries `work` and optional change metadata:

| Field | Meaning |
| --- | --- |
| `change` | `new`, `redefined`, `rebound`, `removed`, or `unchanged` |
| `reasons` | `function_changed`, `window_changed`, `roles_changed`, `parameters_changed`, `outputs_changed`, `bindings_changed`, `activity_changed` |
| `calculate` | Half-open `[start, end)` nanosecond ranges to recalculate |
| `retract` | Half-open `[start, end)` nanosecond ranges whose stored results are removed |
| `windows`, `input_rows` | Upper bounds on windows evaluated and input rows read |
| `output_rows` | Stored output rows replaced or removed |
| `affected_by`, `may_change` | Upstream changing instances; work runs only if their outputs change |
| `within_limits` | Whether the work fits one evaluation pass |
| `potential` | Potential downstream `anchors`, `windows`, `input_rows`, `uncertain` |

Each instance also includes `changes` (old/new `parameters`, `active_from`,
`active_until`), and each report includes transform-wide `fields` (`window`,
`inputs`, `outputs`), binding `changes`, and `code` (`changed` definitions,
`distributions` `[old, new]`, `runtime`, `widened`).

### Instance status

| Status | Means |
| --- | --- |
| `ready` | Every required input is bound (in a preview or `scopes` lookup) |
| `active` | Installed, current, and running |
| `pending` | Plan change awaits publication |
| `activating` | Evaluator has not processed activation yet |
| `backfilling` | Historical work remains |
| `held` | Upstream dependency limits its frontier |
| `failed` | Calculation failed |
| `paused` | Paused by operator |
| `waiting` | Input or collection input has no match yet |
| `ambiguous` | Single-stream input matched multiple streams (reload fails) |

## Transform status and runtime

`client.list_transforms()` summarizes installed transforms;
`client.inspect_transform(name)` returns `{"transform": ...}` with `status`,
`error`, `stale`, `failures`, `paused_upstream`, `warnings`, `definition`, and
`instances`. See [What a calculation is](transform-class.md#what-a-calculation-is)
for code/package capture and runtime checks, and
[Server configuration](../server/configuration.md) for worker pool settings.

Failed calculations retain their last successful outputs and hold downstream
readers. A corrected reload, changed input, or `client.retry_engine()`
triggers recovery and clears failure status once caught up.

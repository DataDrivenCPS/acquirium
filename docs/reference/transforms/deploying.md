---
title: Installing transforms
---

## The configuration lists the transforms

The server installs the transforms and canonicals its configuration lists, and only
those. Each `[[transforms]]` entry names a spec, `path/to/module.py:name`, where
`name` is a module-level transform or canonical instance, or a list of them:

```toml
[[transforms]]
spec = "transforms/turbidity.py:transforms"

[[transforms]]
spec = "transforms/pumps.py:pump_efficiency"
```

A relative path is relative to the configuration file. `spec` is an entry's
only key: constants such as limits belong in the declaring file.

The server installs the configured transforms when it starts, and `aq.init` waits
for that before it returns. After editing the configuration or a captured
file, run `acquirium reload` (or `client.reload()`). A reload reads the
configuration again and installs exactly what it lists, as one plan, ordered
so each transform comes after the transforms it reads:

- A transform no longer listed is removed. Its current outputs are retracted;
  historical versions remain, and output ownership stays reserved.
- An unchanged transform keeps its outputs and recalculates nothing.
- A changed transform recalculates the history of the instances the change reaches.

If an entry fails to load, has an ambiguous input, reads an unlisted transform,
forms a cycle, or takes over a name another file installed, the server rejects
the new plan; see [When a reload is refused](#when-a-reload-is-refused).
`acquirium reload --dry-run` reports the transforms added and removed, each
instance's change, and every declaration conflict.

## Installation outcomes

Use `client.preview(sensor)` to try a proposal alongside installed transforms.
Use `acquirium reload --dry-run` to check the entire configuration, including
removals and bindings to proposed actor outputs. Both load Python declarations.
Keep module imports free of side effects.

| Last step reached | What remains and what to do |
|---|---|
| Validation refused the configuration | Correct the reported entry or declaration conflict. The previous plan remains installed. |
| Actor output registration began | Registrations may remain even if compiling the new plan fails. Inspect the report before retrying. |
| Plan accepted, publication pending | Keep the receipt. Once it publishes, repeat the reload to apply the actor configuration. |
| Plan published, actor setup failed | The plan, healthy actors and failed actor's checkpoint survive. Fix the named error and retry. Unchanged healthy processes keep running. The CLI exits 1 even with `--wait` or `--json`. |
| Actors reconciled | The installation is complete. Historical calculations may still be running. |

```python
deployment = client.reload()
if not deployment.installed:
    print("Retry reload after publication", deployment.receipt)
elif deployment["actors"].get("failed"):
    print("Check actor setup", deployment["actors"]["failed"])
else:
    print(deployment.wait(timeout=60))
```

A wait follows [the affected scopes](../../how-to/observe.md) at the
installation epoch. Check the returned state. A timeout leaves work running.
At startup, `GET /startup` sets `installed` when the attempt finishes, even
on failure. Check `error`, `failure`, `failed_drivers` and the per-actor
results. A successful later reload can mark the initial error `resolved`.

Large activations whose history exceeds Escapement's chunked backfill
budget publish immediately with status `"backfilling"` and catch up across
bounded background epochs; while a canonical stream is backfilling, reads of
`view="canonical"` fall back to its prior ready stage. Transform inputs do not
fall back: a transform that reads the stream waits until the backfill
finishes, and inspection reports it `held`. It never
calculates on values the canonical is about to replace.
`client.engine_status()` reports `evaluating` and `backfilling` progress.

## When a reload is refused

The server checks the whole configuration before it changes anything. It
stops at the first entry that fails and reports these details:

- the kind of declaration and its name, when known
- the configuration file and the entry's spec
- the source line
- the underlying error
- for a binding problem, the input and the scope
- what was expected and how to fix it

The report also says how far the reload got:

| Outcome | Means |
|---|---|
| `Reload rejected. Nothing was changed.` | The server found the problem before it changed anything |
| `Accepted receipt N: the transform plan awaits publication ...` | Not an error: the plan installs when the engine publishes it. Actors keep running until a retry of the same reload reconciles them |
| `Reload failed. Changes had begun when it stopped.` | The failure came after a change. The report lists what is installed now |

Every report ends with `Installed now`, the transforms installed and the
actors running and stopped. The CLI prints the report, `acquirium reload
--json` returns it as JSON, `client.reload()` raises `ReloadError` with it
in `.report`, and the server log records it.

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

Each transform and actor name remembers the file and target that installed
it, such as `fletcher/cleaning.py:cleaner`. The server records this location
relative to the configuration file, or as an absolute path for a file outside
its folder, so two spellings of one file are the same location. A reload that
declares a name from the location that installed it proceeds as usual.
A reload that declares an installed name from another location is refused,
because two people's files that both use a common name such as
`clean_temperature` would otherwise replace each other without notice:

```text
Reload rejected. Nothing was changed.

Declaration conflicts

  Transform    clean_temperature
  Installed    fletcher/cleaning.py:cleaner
  Proposed     mete/cleaning.py:cleaner

To accept these replacements, run:
  acquirium reload --allow-replacement

Installed now
  Transforms           clean_temperature
  Actors running       model_trainer
```

`acquirium reload --allow-replacement`, or `client.reload(allow_replacement=True)`,
accepts the replacements that reload lists, and only for that reload. The
server records the new locations once the installation succeeds. A
refusal before publication leaves the old locations in place. While a
reload waits for the engine to publish, the old locations stay until the
publication is adopted. Two entries in one configuration that declare the
same name are always refused, even with the flag.

Moving a transform's file without changing its calculation is a conflict to
accept once. The new location is recorded, and the transform keeps its outputs
and recalculates nothing, because a location is an annotation, not part of the
definition. Removing an entry and reloading frees the name for any file.

A transform or actor installed before Acquirium recorded locations has no
location. Acquirium does not guess one. It reports `(not recorded: installed
before locations were kept)`, and the first reload that declares the name
needs `--allow-replacement`. After that, the location is recorded.

The server imports each file under its file name. A file with the same name in
another folder, such as `mete/cleaning.py` after `fletcher/cleaning.py`, loads
on a running server: the dry run lists the conflict, a normal reload refuses
it, and `--allow-replacement` installs it without a restart. While a file
loads, its imports of the modules beside it, such as a `helpers.py`, get its
own folder's modules, not those of another folder's file. A dry run or a
refused reload leaves the running transforms and actors with their own
modules. A file named like an installed module is still refused, because it
would replace that module; rename it.

### When the server starts with a refused configuration

When the server starts with a configuration whose transforms or actors are
refused, for a conflict or an invalid entry, the server still starts. It
recovers the transforms that were installed before. It stops every configured
actor, including those without a conflict, and keeps their checkpoints and
timers. `aq.init` and the `/startup` route report the failure with the
same details as a reload, and the server log records it:

```text
The server started without installing its configuration. Its previously installed transforms were recovered.

Declaration conflicts
  ...

Installed now
  Transforms           clean_temperature
  Actors running       none
  Actors stopped       heartbeat, model_trainer (checkpoints and timers kept)
```

To continue, fix the configuration and run `acquirium reload`, or accept the
conflicts with `acquirium reload --allow-replacement`. Either one installs
the configuration and starts the actors from their checkpoints. Until then,
`acquirium doctor` shows the startup failure. A refused reload on a running
server never stops actors that are already running.

## Previewing a change

Use [simulation](../../how-to/simulate-transforms.md) to see candidate
values. A preview answers which bindings and results a deployment could
affect. Matching results in a trial do not exempt code from the usual
deployment identity checks.

`client.preview(*instances)` reports what installing instances beside the
installed transforms would do, and `acquirium reload --dry-run` does the same
for everything the configuration lists. Neither calculates nor installs
anything. The comparison is with the plan installed at the snapshot the
preview read, its `epoch`.

```python
import acquirium as aq
from turbidity import transforms

client = aq.init()
for report in client.preview(*transforms):
    for instance in report["instances"]:
        print(report["name"], instance["scope"], instance["status"], instance.get("work"))
```

Each report lists every instance with its `scope`, `status`, what each input
matched and the stage it reads. An instance with every input bound has `work`:

| Field | Meaning |
| --- | --- |
| `change` | `new`, `redefined` (its calculation changed), `rebound` (only its inputs or activity bounds changed), `removed` or `unchanged` |
| `reasons` | Every reason the instance changes, below. A new or removed instance has none |
| `calculate` | The time ranges whose windows are recalculated, as `[start, end)` nanosecond pairs. Overlapping and touching ranges are merged; gaps between them are kept |
| `retract` | The time ranges whose stored results are removed with nothing calculated in their place, kept apart from `calculate` |
| `windows`, `input_rows` | At most how many windows are calculated and readings read |
| `output_rows` | How many stored results the change replaces or removes |
| `affected_by` | The instances upstream, one step away, that change. Their results may change this instance's inputs |
| `may_change` | Whether `affected_by` names any; such work happens only if their results do change |
| `within_limits` | Whether the counted work fits one evaluation pass's limits; larger work spreads over several |

| Reason | Means |
| --- | --- |
| `function_changed` | The calculation's code changed: a definition it uses, or a version of a library it uses (`code` below) |
| `window_changed` | The window changed |
| `roles_changed` | The inputs it declares changed |
| `parameters_changed` | An instance parameter changed |
| `outputs_changed` | Its outputs changed |
| `bindings_changed` | What an input matched changed |
| `activity_changed` | `active_from` or `active_until` changed |

Several reasons can apply at once. A window change regenerates the code
Acquirium installs for a transform, but is reported as `window_changed`
alone unless the calculation changed too.

Each instance also has `changes`, its old and new values: `parameters` by
name, and `active_from` and `active_until`. Each report adds the
transform-wide `fields` that changed (`window`, `inputs`, `outputs`), the
binding `changes` with messages, and when the code changed, `code`:

| Field | Meaning |
| --- | --- |
| `changed` | The definitions that changed, as `file → name`. `(top level)` is code that runs as the module loads; `(whole module)` a module tracked whole; `(statement order)` a change of order where order counts |
| `distributions` | The libraries whose installed version changed, as `[old, new]` |
| `runtime` | `interpreter` or `adapter` when the worker's Python or Acquirium's adapter changed |
| `widened` | Why any module is tracked whole; see [What a calculation is](transform-class.md#what-a-calculation-is) |

Reports cover the transforms passed in and every installed transform the
change removes or reaches downstream. `acquirium reload --dry-run` prints them
as text:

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

The preview keeps two kinds of work apart:

- **Direct** work is what the activation schedules itself: the windows a
  redefinition, a rebinding or new activity bounds make it calculate, and
  the stored output it retracts.
- **Potential downstream work** is what transforms reading that output may
  then calculate. It runs only where what they read actually changes: a
  reader whose input comes back the same calculates nothing. Each reader is
  counted once however many changed transforms it reads, and an instance
  with direct work counts only what lies outside it.

Ranges follow each reader's window. A transform that reads an hour back is
exposed an hour later than the change, so `HourlyMean`'s ranges above end
an hour after `Cleaning`'s (`--verbose` shows them). *Earliest* is the
first window anything may change.

Times are UTC and ranges are half-open. The counts come from the extents of
the stored readings, without reading them, so they are upper bounds: a
window with no readings in a range is counted but not calculated. The
warnings say what the counts cannot:

- A transform that reads its own output, such as a running total, carries a
  changed result on until its results stop changing. The preview shows
  where that can start, not where it stops.
- Where a changed transform writes output that has never been stored, such
  as a new transform or a new window, readers may get windows that no
  extent shows yet. Their counts are marked as not including them.

`--verbose` adds every instance, with all of its ranges, the instances it
depends on and its output streams:

```text
  Rollup / Engineering Hall  (potential)
    May calculate        2025-01-01 – 2025-02-02
    Potential windows    ≤ 32, reading ≤ 1,490 row(s)
    Depends on           HourlyMean / Engineering Hall, HourlyMean / Library
    Outputs              value → rollup_engineering
    Earliest             2025-01-01
```

`--json` prints the document the text is drawn from. Each instance's `work`
holds `calculate`, `retract`, `windows`, `input_rows` and `output_rows`
for its direct work, and `potential` for the rest: `anchors` (its ranges),
`windows`, `input_rows` and `uncertain`. `sequential` says it reads its own
output and `earliest` gives its first affected anchor; `outputs` maps its
ports to the streams they write.

`client.list_transforms()` lists the installed transforms, and `client.inspect_transform(name)`
reports one transform's state and instances. For operating steps and failure
recovery, see [install and inspect transforms](../../how-to/check-deploy-transforms.md).

### Instance status

| Status | Means |
| --- | --- |
| `ready` | Every required input is bound, including in a preview or scope lookup |
| `active` | The installed instance is current and running |
| `pending` | A plan change awaits publication |
| `activating` | The evaluator has yet to process the activation |
| `backfilling` | Its own historical work remains |
| `held` | A dependency limits its frontier |
| `failed` | Its calculation failed |
| `paused` | An operator paused this transform |
| `waiting` | An input has no match yet, or a collection input has none |
| `ambiguous` | An input matches more than one stream. A reload with it fails |

### What installing captures

Installing captures the file of each class and the local modules it imports,
and pins the installed distributions its calculation uses; see
[What a calculation is](transform-class.md#what-a-calculation-is). Installing the
same instance again changes nothing. Installing after editing a definition the
calculation uses, or after upgrading a library it uses, recalculates that
transform's history, and a dry run shows how much work that is. Other edits
leave the installed transform as it is, still running the code captured when
it was installed. If the worker reports a runtime mismatch after an upgrade,
run `acquirium reload` to accept the current runtime.

Installed libraries come from the worker's Python environment. Manage package
installation, and external assets such as models, as part of the server's
environment. Complete any work a calculation spawns before it returns.

### Transform status

`client.inspect_transform(name)["transform"]` reports the published plan.
A `pending` activation can still be in progress. An instance with ready
input bindings can be `activating`, `backfilling`, `paused`, `failed` or
`held`. When an upstream pause holds a reader, `paused_upstream` names
the transforms it is waiting for.

If at least one instance is behind, `stale` is true and `failures` gives
details per instance. A [comparison](../client/transforms.md#comparison-frames)
reads the values already published and warns when the baseline may be
incomplete in the selected ranges. It never waits for a build.

Failed calculations retain their last successful outputs. Readers wait
for recovery. A corrected reload, a changed input or `retry_engine()` can
trigger another attempt. Recovery incorporates missed changes before
clearing failure status.

Worker-pool settings and limits are in [server configuration](../server/configuration.md).

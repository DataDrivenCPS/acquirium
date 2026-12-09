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
for that before it returns. If the install fails, the server keeps running the
transforms recovered from its last run, and `aq.init` reports the error. After editing the configuration or a captured
file, run `acquirium reload` (or `client.reload()`). A reload reads the
configuration again and installs exactly what it lists, as one plan, ordered
so each transform comes after the transforms it reads:

- A transform no longer listed is removed. Its current outputs are retracted;
  historical versions remain, and output ownership stays reserved.
- An unchanged transform keeps its outputs and recalculates nothing.
- A changed transform recalculates the history of the instances the change reaches.

If an entry fails to load, has an ambiguous input, reads an unlisted transform, or
forms a cycle, the server rejects the new plan. `acquirium reload --dry-run`
reports the transforms added and removed, and each instance's change.

A reload waits up to 30 seconds for the engine to publish the new plan. If
the wait expires, the accepted plan stays in the engine and is installed when
it publishes. Large activations whose history exceeds Escapement's chunked backfill
budget publish immediately with status `"backfilling"` and catch up across
bounded background epochs; while a canonical stream is backfilling, reads of
`view="canonical"` fall back to its prior ready stage. Transform inputs do not
fall back: a transform that reads the stream waits until the backfill
finishes, and inspection reports it `stale` with the reason `held`. It never
calculates on values the canonical is about to replace.
`client.engine_status()` reports `building` and `backfilling` progress.

## Previewing an instance

`client.preview(*instances)` reports what installing instances beside the
installed transforms would do, without changing anything. Each report lists every
instance with its `scope`, `status`, what each input matched and the stage it
reads, and its `work`: the change from the installed version, the estimated
windows, input rows, and stored output rows that may be replaced or
retracted. `may_change` flags a dependency that could change the instance's
inputs, and `within_limits` checks the counted work against engine limits.

```python
import acquirium as aq
from turbidity import transforms

client = aq.init()
for report in client.preview(*transforms):
    for instance in report["instances"]:
        print(report["name"], instance["scope"], instance["status"])
```

`client.list_transforms()` lists the installed transforms, and `client.inspect_transform(name)`
reports one transform's state and instances. For operating steps and failure
recovery, see [install and inspect transforms](../../how-to/check-deploy-transforms.md).

### Instance status

| Status | Means |
| --- | --- |
| `ready` | Every input is bound |
| `waiting` | An input has no match yet, or a collection input has none |
| `ambiguous` | An input matches more than one stream. A reload with it fails |

Once installed, an instance reports the runtime status described under
[Transform status](#transform-status) instead.

### What installing captures

Installing captures each class's calculation, as
[What a calculation is](transform-class.md#what-a-calculation-is) describes.
Installing the same instance again changes nothing; a new calculation
recalculates the transform's history, and a dry run shows how much work that
is. If the worker reports a runtime mismatch after an upgrade, run
`acquirium reload` to accept the current runtime.

Installed libraries come from the worker's Python environment. Manage package
installation, and external assets such as models, as part of the server's
environment. Complete any work a calculation spawns before it returns.

### Background refresh

Set `freshness = "asynchronous"` on an `aq.Transform` class to run an expensive calculation,
such as a rolling aggregate over a long history, on Escapement's background
workers. Transforms default to `"synchronous"` and evaluate as part of the
epoch that changed their inputs.

The refresher reads a published snapshot and computes the affected windows.
Source writes continue publishing, and readers use the results already
published while the refresh runs. A successful refresh publishes its results
together with updates to synchronous transforms that read them.

Window declarations set the event-time calculation intervals. The refresher
runs when work is due. Publishing a reload or write receipt can precede
the first results from an asynchronous transform.

### Transform status

`inspect_transform(name)["transform"]` includes `freshness` and `status`, and
each of its instances has a status of its own:

| Status | Means |
| --- | --- |
| `active` | Current |
| `pending` | A plan publication is in progress |
| `refreshing` | A background refresh is due or in progress |
| `backfilling` | A large activation is catching up across background epochs |
| `failed` | An evaluation error or a rejected refresh |
| `stale` | Held behind an upstream failure or backfill |

A transform reports `failed` if any instance failed; otherwise `pending`
during a publication, the status its behind instances share, or `stale` when
they differ. The
inspection describes the currently published plan.

When any instance is behind, `stale` is `True` and `failures` maps each such
scope to a record: `reflects`, the epoch its output reflects; `reason`; the
error `message` of a failed instance; and, with the reason `held`, `by`, the
upstream instances holding it. `engine_snapshot()["failures"]` reports the
same records by output stream.

### Failure and recovery

A failed calculation keeps its last successful outputs; one that never
succeeded has none. Readers of a failed synchronous transform are held until
it recovers, while raw readings and independent branches continue publishing.
Readers of an asynchronous transform continue using its last published output,
including after a failed refresh. Failure status is committed with the values
and survives restart.

A corrected reload, a change to a failed instance's inputs, or
`retry_engine()` requests another attempt. Recovery recomputes the affected
branch from current inputs, including corrections and deletions received
while it was held, and publishes the recovered results together with their
downstream updates before clearing the failure status. A database commit
failure still stops publication globally.

Worker-pool settings and limits are in [server configuration](../server/configuration.md).

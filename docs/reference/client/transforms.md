---
title: Transforms and engine status
---

| Method | Result |
| --- | --- |
| [`scopes(transform, *, ready_only=False)`](#scopes) | Resolve scopes of a local proposal or installed name |
| [`simulate(transform, *, scope=None, start=None, end=None, ranges=None, parameters=None, compare=False)`](#simulate) | Return one Polars frame per port for one independent calculation |
| `reload(dry_run=False, allow_replacement=False)` | Validate and install configured transforms and actors. Use `dry_run=True` to preview conflicts and `allow_replacement=True` to accept replacements for this reload. See [ReloadError and its report](../transforms/deploying.md#when-a-reload-is-refused) for `.report`, `.stage` and `.conflicts`. |
| `preview(*instances)` | Print the impact including downstream work. Iterate over requested reports in order or use `preview.reports` for all reports |
| `list_transforms()` | Read a mapping of names to handles with server counts |
| `inspect_transform(name, *, status=None, scope=None)` | Report one transform's instances, bindings, warnings and failures |
| `engine_status()` | Report publication progress, capacity and failures |
| `engine_snapshot()` | Capture a published epoch and active plan |
| `retry_engine()` | Request another attempt for failed operators |
| `preview_recompute(name, scopes=None, ranges=None, *, start=None, end=None)` | Print estimated work per scope. Call `preview.run()` to submit that selection. The `downstream` map lists readers, paths (`via`), earliest anchors and potential work. Treat window and row counts as upper bounds and check `uncertain`. |
| `recompute(name, scopes=None, ranges=None, *, start=None, end=None, request_id=None, expect=None)` | Rerun selected windows. The returned `Recomputation` supports `status()` and `wait(timeout=)`. With `expect`, changing the selection raises `RecomputeSelectionMismatch`. Removing or replacing a target raises `RecomputeTargetChanged`. |
| `recomputation(request_id)` | The `Recomputation` admitted under that ID |
| `pause(name, wait=False)` | Pause all scopes. The result gives `transform`, `state` and `since`. The state moves from `pausing` to `paused` when in-flight work publishes. Pass `wait=True` to wait for that transition or a number of seconds to limit the wait. |
| `resume(name)` | Evaluate a paused transform again, without waiting for its catch-up |
| `wait(receipt, timeout=30, built=False)` | Wait for one receipt, a write result or a collection of either. Set `built=True` to wait for builds too |


Inspection can report `pending` during plan activation. Transforms are installed
only from the configuration; see [installing transforms](../transforms/deploying.md) for details.

## Observation handles

See [Check a server and follow a deployment](../../how-to/observe.md) for a worked example.

| Call | Result |
|---|---|
| `acq.status()` | Timestamped mapping with attribute access to `reachable`, `engine`, `transforms`, `drivers`, `actors`, `memory`, `uptime` in seconds, `startup`, `issues`, `errors` and `unavailable`. Use `exit_code(check=True)` for unattended checks. |
| `acq.drivers[name]` | Driver observation from one listing. `last_attempt`, `last_success` and `last_write` are UTC ISO strings or None. `last_error` and `last_write_error` hold time and exception kind for the last collection and submission failures. `last_rows` counts rows from the last successful collection. `status()` returns a fresh handle or None. |
| `deployment = acq.reload()` | Mapping with the original report plus attributes `added`, `removed`, `changed`, `unchanged`, `transforms`, `epoch`, `installed`, `failed_actors` and `receipt` (None when no request was needed). A pending install has no epoch or final changed/unchanged breakdown. Dry runs return the preview mapping. |
| `deployment.status()` | One scoped observation. States are `admitted`, `evaluating`, `building`, `caught_up`, `blocked`, `removed`, `superseded`. |
| `deployment.wait(timeout=None)` | Repeat while evaluating or building. Check the returned state before using results. Timeout raises `TimeoutError`. |
| `t = acq.list_transforms()[name]` | A name on this server. `t.summary` is the original observation. `t.status()` reads a fresh one or returns None. |
| `t.wait(timeout=None)` | Same barrier for this transform's observed generation and target, including all runnable scopes. |
| `t.instances(status=None, scope=None)` | Read matching scope details without the shared declaration. Direct `acq.inspect_transform` includes it under `["transform"]["definition"]`. |
| `t.instance(scope)` | One scope or KeyError. `status()` reads it again. `outputs` maps ports to bound Stream objects. |
| `t.history(*, after=None, limit=32, scope=None)` | Plan changes by activation epoch. `after` is exclusive. |
| `t.activity(*, after=None, limit=32, scope=None)` | Recorded changed instances by pass, with commit nanoseconds. Both calls fetch the requested number of epochs automatically, starting from the latest range unless you supply `after`. |

Deployment waits track changed runnable scopes and their affected readers.
An independent scope edit leaves this target valid. Any replacement within
the target supersedes it. A no-change deployment has no work to wait for.
Transform waits cover the entire observed transform. Restart invalidates
both kinds of installation token. For both waits and recomputation, zero
makes one observation and `None` sets no overall deadline. A finite positive
budget applies to polling, requests and accepting the final response.
[Transport limits and retry semantics](../../how-to/observe.md#deploy-and-follow-calculations)
apply.

## Scopes

`client.scopes(transform, *, ready_only=False) -> list[str]` takes an
`aq.Transform` or `aq.CanonicalTransform` instance, including one defined
in a notebook, or an installed transform name. It returns all resolved
[scope identifiers](../transforms/inputs.md#scopes). A proposal uses
the graph compiler. A name reads the installed plan's binding report.

`ready_only=True` excludes scopes with missing or ambiguous inputs. A
ready binding can have no readings, a paused calculation or an unfinished
backfill. Readiness says nothing about execution progress.

## Simulate

```text
client.simulate(transform, *, scope=None, start=None, end=None, ranges=None, parameters=None, compare=False)
```

Pass a **local instance** with its input bindings. Only the client runs
the proposed class. The server resolves the bindings and supplies the
readings, including query aliases, canonical stages and conversion factors
as in deployment. No calculation code is downloaded or sent. To supply
your own frames, use [the class method](../transforms/transform-class.md#offline-simulation).

- `scope` selects one identifier. Omit it only when exactly one scope
  matches before filtering by readiness. The selected scope must be ready.
  Loop over `client.scopes(transform, ready_only=True)` for multiple scopes.
- Use `start` (inclusive) and `end` (exclusive) for one interval. Either bound
  can be omitted. For disjoint intervals, pass `ranges` instead. Both forms select [window anchors](../transforms/transform-class.md#selecting-windows)
  within the proposed instance's resolved activity bounds. Omit all bounds for
  all eligible history. A fixed bucket can return timestamps beyond the
  exclusive range end if its anchor was selected.
- `parameters` is a JSON-compatible mapping. Its keys override the
  merged declaration and scope defaults for this call. Other keys retain
  their resolved values.
- `compare=False` returns a dictionary of [output frames](../transforms/transform-class.md#offline-simulation)
  keyed by port. With `True` or an installed name, it returns comparison frames.

The input and comparison reads share one published snapshot. A concurrent
write can affect the next call. A metadata edit during resolution can
raise HTTP 409, in which case retry the whole call. Batches reuse
overlapping input history and drop obsolete pages. The client needs space
for a window and its calculation, input batches and the accumulated
results. A comparison also needs the selected baseline and joined frames.

Only independent calculations are supported. A failure stops the trial,
closes the stream and re-raises the Python exception with its traceback
and a note naming the transform, scope, UTC anchor and a single-window
`ranges` argument. No partial result is returned. User code has the
normal permissions and side effects of the calling process.

## Comparison frames

`compare=True` uses the proposed name. `compare="production_pca"` uses
that installed name. Both require an installed instance at exactly the
selected scope. Without `for_each` an ordinary transform's scope is its
name, so independently named, unscoped instances have different scopes.
A missing transform or instance raises an error. If the instance exists
but the period has no stored rows, every simulated row is `added`.

There is one frame per port in the union of installed and proposed
ports. Each frame has its own sorted union of timestamps, with no row
when both sides are missing.

| Column | Meaning |
| --- | --- |
| `time` | UTC timestamp at nanosecond precision |
| `stored`, `simulated` | Number or text on each side, null when absent |
| `difference` | Simulated minus stored for paired numbers, otherwise null |
| `status` | `unchanged` for equal readings, `changed` for different readings, `added` for simulated only and `removed` for stored only |

Finite numbers compare exactly, including equality of positive and
negative zero. Text matches exactly. A number and the same characters
as text differ. A canonical port can contain both kinds, in which case
that side uses a Polars `Object` column. New and removed ports follow
the same row rules.

Comparison returns immediately, including during backfill. If a selected
anchor may be incomplete, a warning gives the first incomplete time when
known or flags the whole selected period. Status and difference still
describe the values actually present. Simulation cannot change deployment
identity or suppress recomputation. See the [worked example](../../how-to/simulate-transforms.md).

## Wait for a write

Choose the question your application needs to answer.

| Question | Call or field |
|---|---|
| Can I stop resending this write? | A receipt with `accepted=True` identifies a durable request. Save its `sequence`. |
| Can a new snapshot see my source write? | Check `result.published` for the whole write. A receipt returned with `wait=0` can still be pending. |
| Has live evaluation reached this write? | `acq.wait(result, timeout=30)` returns a snapshot report after the evaluator reaches every request in the write. |
| Has the engine caught up on outstanding builds too? | `acq.wait(result, built=True, timeout=120)` also waits for buildable work. Inspect the report for paused, failed or held outputs. |
| What can I see right now? | `acq.engine_snapshot()` returns `epoch`, `evaluated`, `applied`, `plan`, `plan_current` and `failures`. |
| Is the engine making progress? | Compare `acq.engine_status()` over time. Look at accepted and applied sequences, evaluation progress, pending work and faults. |

The `failures` map includes outputs that are **behind**, even during normal
backfill. Check the reason and frontier for the output you need. A false
`plan_current` means the published plan has yet to catch up with the graph.
The receipt sets a lower bound. A read with `after=result`, `after=receipt` or `after=[first, second]`
also waits for live evaluation. Without an explicit `epoch`, the read selects
the latest snapshot after the wait, including corrections published since
that receipt.
To compare an input and its derived output, take both epochs from the
same snapshot. Read the input at `evaluated` and the output at `epoch`.
Check `failures` for the affected scope first.

```python
result = acq.insert_timeseries("lab", "temperature", [("2026-01-01", 21)], wait=0)
report = acq.wait(result)
for stream, behind in report["failures"].items():
    print(stream, behind)
```

For an insert split into several requests, `acq.wait(result.receipts[0])`
waits through just the first request. `acq.wait(result.receipts)` and
`acq.wait(result)` both cover the entire insert.

```python
writes = [acq.insert_timeseries_batch(source, streams, wait=0)
          for source, streams in batches]
snapshot = acq.wait(writes, built=True)
```

A collection uses one request and one timeout for the highest sequence.
An empty collection returns the current snapshot. Keep all writes on the
same server. The client checks the address on receipts it created, but
plain dictionaries saved as JSON carry no server address.

A timeout leaves accepted work in progress. You can wait again with the
same result. Publication flags describe the original replies and do not
refresh when you wait.

## Recover a calculation

- **Bad input.** [Correct the reading](../../how-to/correct-a-reading.md).
  The engine finds affected windows automatically.
- **Failed calculation.** Inspect the error with `acq.inspect_transform(name, *, status=None, scope=None)`.
  Fix the environment, or preview and reload changed code. Use
  `acq.retry_engine()` to request another attempt for failed calculations.
  It returns engine status. Check the affected instance again.
- **Maintenance.** Use `acq.pause(name, wait=True)` to let in-flight work
  finish. The pause applies across scopes and survives restart. Writes
  continue. `acq.resume(name)` lets it catch up in the background.
- **Deliberate rerun.** Review one scope for October 1. The preview keeps
  the selection and checks the installed plan again on submission.

```python
from uuid import uuid4

preview = acq.preview_recompute(name, scopes=[scope], start="2025-10-01", end="2025-10-02")
print(preview)
# After review, save an ID if you need to reconnect.
request_id = uuid4().hex
job = preview.run(request_id=request_id)
print(job.status())
print(acq.recomputation(request_id).wait(timeout=120))
```

A stale preview requires another review. Omitting both selectors requests
all scopes and all eligible history. Completion describes the requested
work. Downstream readers can still be catching up. See
[Recompute history](../../how-to/check-deploy-transforms.md#recompute-history).

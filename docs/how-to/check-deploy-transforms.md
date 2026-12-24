---
title: Install, inspect, and repair transforms
---

Installing a transform can mean recomputing months of history. This guide shows
how to see what a change will do before you make it, how to check on a transform
afterwards, how to change its code, and how to recover when a calculation
fails. The examples continue from [Write a soft sensor](write-soft-sensors.md),
on the sine-wave server with `wave_calculations.py` installed.

## Preview a change

Before switching `wave-mean` from fixed buckets to a rolling window, preview
how much history the change would recompute. Edit `BucketMean` in
`wave_calculations.py`:

```python
    window = aq.Rolling(lookback="4s", step="2s")
```

Then, in a new Python session, preview the file's instances:

```python
import acquirium as aq
from wave_calculations import transforms

client = aq.Acquirium(server_url="127.0.0.1", server_port=8000)
for report in client.preview(*transforms):
    print(report["name"], report["warnings"])
    for instance in report["instances"]:
        print(" ", instance["scope"], instance["status"], instance["work"])
```

Each report lists every instance with its scope, what each input matched, and
its `work`: the change from the installed version and why (`redefined`, for
`window_changed`), the time ranges it would recalculate, and at most how many
windows, input rows and stored results that involves. `high-mean` reads
`wave-mean`, so it names `wave-mean` in `affected_by` and its `may_change`
flag is set: it recalculates only if `wave-mean`'s results change. The counts
depend on how much data the driver has produced. See [previewing a
change](../reference/transforms/deploying.md#previewing-a-change) for the
fields.

A preview never calls `calculate`. To see the proposed values, use
[simulation](simulate-transforms.md) first. Run `BucketMean.simulate`
on local frames or `client.simulate` on stored history. Add `compare=True`
to check the values against the currently published results.

Check each instance's `status` as well. A `waiting` instance has an input that
matches no streams. That is allowed, because a driver may not have registered
them yet, but more often it means the query is narrower than you meant. An
`ambiguous` instance has an input that matches several streams; a reload with
it fails until the query is narrowed or the label is declared in
`collection_inputs`.

`acquirium reload --dry-run` reports the same for everything the
configuration lists, as text, without installing anything. After the driver
has run for about 40 minutes it prints something like:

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

`wave-mean` is the direct work: the new window recalculates its history.
`high-mean` reads it, so it may recalculate too, but only where
`wave-mean`'s results actually change. The new window writes outputs at
times none were stored before, which no count can see yet, so the warning
says the count may be short. `--verbose` lists every instance with all of
its ranges and what it depends on.

Add `--json` for the document the text is drawn from.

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

Edit the class's file and run `acquirium reload`. Installing captures the file
as it is then, with the local modules it imports and the versions of the
libraries it imports, and saves a copy. Editing or removing the original file
does not change a running transform until the next reload.

A reload recalculates a transform only when its calculation changed: a
definition its class uses, directly or through other definitions, in its file
or in a local module, or the version of a library one of them uses. Several
transforms can share a file and a helper module. Say `sensors.py` holds
`Cleaning` and `Score`, and both import `helpers.py`, but only `Cleaning`
calls `helpers.remove_outliers`. Then:

| Edit | Recalculates |
| --- | --- |
| `Score.calculate` | `Score` |
| `remove_outliers`, or a constant or helper it uses | `Cleaning` |
| Another function in `helpers.py` that neither uses | Nothing |
| Comments, blank lines, formatting | Nothing |
| The order of definitions | Nothing, unless order can change a result |
| An instance declaration, such as `score = Score(name=..., for_each=...)` | Nothing for the classes; the plan changes as usual |
| An upgrade of a library `Score` imports | `Score` |

A dry run names the definitions that changed, here
`helpers.py → remove_outliers` under *Function changed* for `Cleaning`'s
instances, and lists `Score` as unchanged. Transforms that read `Cleaning`
appear under *Potential downstream work*, counted apart. They recalculate
only where `Cleaning`'s results change.

When Acquirium cannot tell which definitions a transform uses, it counts more
of the code rather than less: code that looks a helper up by name
(`getattr(helpers, name)`) makes every edit to `helpers.py` count, and the dry
run says so under *Tracked whole*. An import whose module name is computed at
run time cannot be captured, so installing it fails and says to use an import
statement. See [What a calculation is](../reference/transforms/transform-class.md#what-a-calculation-is).

A reload also records a changed worker runtime. A dry run shows how much work
that involves.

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

A reload recalculates what a code change touches. A change Acquirium cannot
see, such as a fix in a service the calculation calls or data it reads from
disk, needs an explicit recomputation. Name the transform, and optionally
scopes and time ranges. Start is included, end is excluded, and `-` or
`None` leaves an end open:

```sh
acquirium transform recompute PCAScore \
    --scope urn:building:engineering \
    --range 2025-03-01 2025-03-08 --range 2025-09-01 2025-09-08
```

The command previews first, in the layout of a deployment preview: the
windows it evaluates again, how many are already due from a backfill (those
run once), rows read and output replaced, then apart, what transforms
downstream may calculate where the results change, and the windows after
the ranges that a transform reading its own output may go on to. Each
reader is counted once, from the first window it may change. `--verbose`
lists every scope with its effective ranges. Then it asks. `--dry-run` only previews, `--yes` skips the question, and
`--wait` waits for the result. If the graph or the transforms change while
you read the preview, it shows the new one and asks again, so a selection
previewed at 30 scopes never quietly runs on 130. If a transform instance it
showed was removed, or replaced under the same name, it recomputes nothing
and says so, even when the replacement's definition is identical: preview
again to see what is installed now. The confirmation also covers the
selection itself. Submitting `expect` with other scopes, other ranges or
another transform than the preview's is refused
(`RecomputeSelectionMismatch`) and nothing runs; the same selection spelled
differently, such as scopes in another order or touching ranges, is accepted.
A request without `expect` runs as submitted.

```python
preview = client.preview_recompute("PCAScore", ranges=[("2025-03-01", "2025-03-08")])
request = client.recompute("PCAScore", ranges=[("2025-03-01", "2025-03-08")],
                           expect=preview["expect"])
request.wait(timeout=600)
```

Leaving out `scopes` selects every instance, and leaving out `ranges`
selects all history. Ranges are cut to each instance's activity bounds. A
range outside them, or an instance that has failed, is skipped with the
reason. A failed instance named alone is refused: retry it with
`client.retry_engine()` once its cause is fixed. The retry resumes its work.

The request belongs to the server, not to the caller. Closing the client, a
timeout (`RecomputationTimeout`) or Ctrl+C stops only the waiting.
`client.recomputation(request_id)` or `acquirium transform recompute-status
ID` finds the request again, after a restart too. A failure holding back
requested windows raises `RecomputationFailed` with the request ID and its
progress. A retry of the failed instance resumes it. The request is complete
once its windows are evaluated and published, whether or not their results
changed. Transforms downstream recalculate where outputs changed, on their own
schedule: check them with `acquirium transform list`. A reload that removes or
redefines a scope supersedes its remaining work, and narrowed bounds
supersede the windows they exclude. The status reports these separately from
completed work, with the reason. Per scope it counts the windows evaluated,
which is exact and stays fixed once the scope is complete, and at most how
many are left, an estimate from the stored readings.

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

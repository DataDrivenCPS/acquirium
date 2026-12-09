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
its `work`: the change from the installed version, and an estimate of the
windows, input rows and stored results it involves. `high-mean` reads
`wave-mean`, so its `may_change` flag is set. The counts depend on how much
data the driver has produced. See [previewing an
instance](../reference/transforms/deploying.md#previewing-an-instance) for the
fields.

The preview does not run `calculate`, so it cannot tell you whether the code
works. Try it on a small frame first, as the
[calculation guide](write-soft-sensors.md#transform-classes) does.

Check each instance's `status` as well. A `waiting` instance has an input that
matches no streams. That is allowed, because a driver may not have registered
them yet, but more often it means the query is narrower than you meant. An
`ambiguous` instance has an input that matches several streams; a reload with
it fails until the query is narrowed or the label is declared in
`collection_inputs`.

`acquirium reload --dry-run` reports the same changes for everything the
configuration lists, without installing anything.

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
input matched and the stream each output is written to. A reload installs
exactly what the configuration lists, all or nothing: if any entry fails to
load or has an ambiguous input, the command prints the error and nothing
changes.

You can also inspect an installed transform from the command line.

```sh
acquirium transform list
acquirium transform inspect wave-mean --json
```

See [Transform commands](../reference/transforms/cli.md).

## Change a calculation

Edit the class's file and run `acquirium reload`. The running transform keeps
the copy captured at the last reload until then.

Changed bytes in any captured file recompute the transform's history, so an
edit anywhere in the file counts, comments included. Keep code that changes
often without changing results in its own file, and run
`acquirium reload --dry-run` first to see how much work a change involves.
[What a calculation is](../reference/transforms/transform-class.md#what-a-calculation-is)
lists what is captured.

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
```text
high-mean  active  active=1  plan=acquirium:...
wave-mean  active  active=1  plan=acquirium:...
wave-ratio  failed  failed=1  plan=acquirium:...
  Error: Traceback (most recent call last):
  ...
  File ".../examples/transformation/ratio.py", line 10, in calculate
    return {"ratio": 1 / inputs["wave"]["value"][0]}
                     ~~^~~~~~~~~~~~~~~~~~~~~~~~~~~~
ZeroDivisionError: float division by zero
```

The reload installs the transform, and the calculation fails on a zero reading.
`wave-ratio` reports `failed`, and any transform that read it would report
`stale`, held until it recovers. Raw readings and unrelated transforms continue
updating, so a published write receipt does not mean a calculation is current:
check its status. [Transform status](../reference/transforms/deploying.md#transform-status)
lists the statuses and the `failures` records.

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

Acquirium recomputes the failed branch from current inputs, including what
arrived while it was held, and clears its failure status.

When the cause is outside the code, such as a missing package, fix that and call
`client.retry_engine()` to request another attempt without waiting for a new
reading. See [failure and recovery](../reference/transforms/deploying.md#failure-and-recovery).

## Remove a transform

Delete its `[[transforms]]` entry and reload. The transform's current results are
retracted; earlier snapshots keep their history. A transform that another listed
transform still reads cannot be removed alone: the reload fails and names it, so
remove both entries together.

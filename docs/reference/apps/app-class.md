---
title: App declarations, windows, and functions
---

## Declarations

```python
aq.App(name, group, inputs, outputs, function, window,
       parameters={}, group_parameters={}, freshness="synchronous")
aq.Canonical(name, measurement, function, window,
             parameters={}, group_parameters={}, unit=None)
```

Both take keyword arguments only.

An `aq.App` derives new measurements. `inputs` maps input names to queries,
`group` names the query alias that splits the work into calls, and `outputs`
maps port names to `aq.Output()`. Each call returns one value per port. See
[App inputs](inputs.md) and [App outputs](outputs.md).

An `aq.Canonical` cleans one measurement in place. `measurement` is a query
with one measurement, and each stream it matches gets its own calls. The
function returns the cleaned series, which becomes what every other reader of
that measurement sees. See [Canonical measurements](outputs.md#canonical-measurements).

`parameters` holds constants for every call, and `group_parameters` maps a
group's URI to values that override them for that group. Both must be JSON.
A changed parameter recalculates the history of the groups it reaches.

## Windows

Window declarations take durations as strings of `<integer><unit>` terms, such
as `"5m"` or `"1h30m"`, or as `datetime.timedelta` values. The units are `us`,
`ms`, `s`, `m` (minutes), `h` and `d`, each at most once and largest first;
months and years are not durations. An origin is a timestamp: a `datetime`, an
ISO string, or UTC nanoseconds, with the Unix epoch as the default.

`aq.Pointwise()` supplies the readings at one timestamp and emits there.
Readings of different streams are not forward-filled to each other's times.

`aq.FixedBucket(width, origin=0)` supplies a half-open bucket and emits at its
start. Results can change before or after the bucket ends; there is no wait for
wall-clock completion.

`aq.Rolling(lookback, step, lookahead="0s", origin=0)` emits at grid points
`origin + k * step`. At time `t` it reads `[t - lookback, t + lookahead]`,
including both endpoints. A correction repairs every window that reads the
changed time. Empty spans produce no results. Overlapping windows reread their
shared history.

Every input drives the windows: a reading on any input can create or change
one. To read the latest value of a slower input, such as a fitted coefficient,
use a rolling window whose lookback is how old that value may be, and take
its last row in the function.

Apps do not choose arbitrary output timestamps or run on a wall-clock schedule.

## Functions

A function is `f(frame, context)`, defined with `def` at the top level of a
`.py` file. A sequential function takes a third parameter named `previous`.
Lambdas, nested functions, and functions defined in a REPL or notebook cannot
be deployed. The [calculation guide](../../how-to/write-soft-sensors.md) walks
through writing one.

### What a function is

Deploying captures the function's whole file, the local modules it imports,
and the versions of the installed distributions it imports. That is the
function's identity: editing any captured file, or upgrading a pinned
distribution, makes a new identity, and deploying it recomputes the app's
history. The running app keeps the captured bytes, so moving or deleting the
originals changes nothing until the next deploy.

Imports are read from the file's syntax, so every `import` statement counts,
including those inside functions and the `if __name__ == "__main__":` block:

- Standard-library modules and Acquirium are part of the runtime.
- A module beside the file, a module that no distribution owns (one found
  through `PYTHONPATH`, say), or a distribution installed from a local
  directory is captured as source, and its own imports are followed.
- Any other installed distribution has its version pinned. The worker checks
  the pins when it loads the function; after an upgrade, redeploy the app.

An import the syntax cannot show, such as `importlib.import_module(name)`, is
not captured. The app file is run as a top-level module, so it cannot use
relative imports; its helpers can.

Because the whole file is the identity, declarations and functions can share
a file. Code that changes often without changing results, such as the script
that deploys the apps, can live in a separate file so editing it does not
recompute anything.

### The frame

The first argument is a Polars frame of the window's readings:

| Column | Type | Holds |
| --- | --- | --- |
| `time` | `Datetime("us", "UTC")` | The reading's timestamp |
| `value` | `Float64` | Its number, or null |
| `text` | `String` | Its text, or null |
| `input` | `String` | The name of the input that read it |
| `stream` | `String` | The stream reference it was read from |
| one per query alias | `String` | The entity or point the row matched through |

Each reading has either a `value` or a `text`. A query alias names a column:
with `.entity("tank", alias="tank").measurement(alias="level")`, each row
carries its `tank` and `level` URIs. A row whose input query has no such alias
holds null there. An alias may not reuse one of the five fixed column names.

### The context

| Key | Holds |
| --- | --- |
| `output_time` | The window's output timestamp |
| `window_start`, `window_end` | The window's half-open bounds |
| `group` | The group's URI, or the app name for `aq.ALL` |
| `parameters` | `parameters` merged with the group's `group_parameters` |

Timestamps are timezone-aware UTC `datetime` values with microsecond
precision. For `Pointwise()`, `output_time` is the readings' timestamp and the
window ends one microsecond after it. For `Rolling()`, `output_time` is the
grid point, and the frame can hold readings before or after it.

### Results

An `aq.App` function returns a dict with every declared port. Each value is a
number, a string for a text port, or `None`, which clears that window's
result. Acquirium stamps the values at `output_time`.

```python
def mean(frame, context):
    return {"mean": frame["value"].mean()}
```

A missing or unexpected port fails the calculation, as does a value of the
wrong kind.

An `aq.Canonical` function returns a Polars frame with `time` and `value`
(or `text`): the cleaned series over its window. Only the row at the window's
`output_time` is kept, so the function can return its whole working series.
A window with no row at its output time has no canonical reading.

Functions use only their inputs and context. Do not query the live graph,
fetch other history, or depend on wall-clock time. Results must not depend on
process lifetime or call order; mutable globals are not calculation state.

### Sequential functions

A function with a third parameter named `previous` runs its windows in time
order, one group at a time. `previous.output_time` is the latest earlier
window that returned values, or `None` before the first, and
`previous.value(port, default=None)` is what it returned on `port`. Those
returned values are the function's state: whatever it carries forward, it
returns. A repair continues until the state and outputs stop changing.

```python
def running_total(frame, context, previous):
    total = previous.value("total", 0.0) + frame["value"].sum()
    return {"total": total}
```

To restart state each day, compare `previous.output_time.date()` with
`context["output_time"].date()`. The
[membrane-monitoring example](https://github.com/DataDrivenCPS/acquirium/tree/main/examples/membrane_monitoring)
uses sequential functions for drift detection and parameter estimation, and the
[daily flow totalizer](https://github.com/DataDrivenCPS/acquirium/blob/main/examples/soft_sensors/transforms.py)
carries its previous rate on a second port.

For diagrams connecting groups, windows, timestamps, and function calls, see
[Soft sensor inputs](../../explanation/soft-sensor-inputs.md).

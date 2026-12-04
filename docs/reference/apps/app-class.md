---
title: App classes, instances, windows, and calculations
---

## Classes and instances

An app has two parts. The class defines the calculation: its input labels,
its outputs, its window, and `calculate`. An instance binds that calculation
to the plant: which streams each input reads, which entities it runs for, and
its parameters.

```python
import acquirium as aq


class PumpEfficiency(aq.Transform):
    inputs = ("flow", "head", "power")
    outputs = {"efficiency": aq.Output()}
    window = aq.FixedBucket("15m")

    def calculate(self, inputs, context):
        flow = inputs["flow"]["value"].mean()
        head = inputs["head"]["value"].mean()
        power = inputs["power"]["value"].mean()
        return {"efficiency": flow * head * context["parameters"]["gravity"] / power}


pumps = aq.Query().entity("pump", alias="pump")
pump_efficiency = PumpEfficiency(
    name="pump-efficiency",
    for_each=pumps,
    inputs={
        "flow": pumps.measurement(alias="flow", quantity_kind="volume flow rate"),
        "head": pumps.measurement(alias="head", quantity_kind="length"),
        "power": pumps.measurement(alias="power", quantity_kind="power"),
    },
    parameters={"gravity": 9.81},
    scope_parameters={"urn:plant/P2": {"gravity": 9.8}},
)
```

An `[[transforms]]` entry with `spec = "pumps.py:pump_efficiency"` installs the
instance. See [Installing apps](deploying.md).

A declaration builds its queries with `aq.Query()`, which has no client. Text
such as `"pump"` or `quantity_kind="power"` is resolved when the server
installs the app, and by your client in `client.preview`, so a name that
matches nothing fails the reload or the preview rather than the import.

### Class attributes

| Attribute | Holds |
| --- | --- |
| `inputs` | A tuple of input labels. Each reads exactly one stream per instance |
| `collection_inputs` | A tuple of labels that read any number of streams, at least one |
| `outputs` | `{port: aq.Output()}`; each window returns one value per port |
| `window` | `aq.Pointwise()`, `aq.FixedBucket(...)` or `aq.Rolling(...)` |
| `freshness` | `"synchronous"` (the default) or `"asynchronous"` |

An `aq.CanonicalTransform` sets only `window`, and defines `calculate(self, readings,
context)`. See [Canonical measurements](outputs.md#canonical-measurements).

### Instance arguments

```python
App(name, inputs, for_each=None, parameters={}, scope_parameters={})
Canonical(name, measurement, parameters={}, scope_parameters={}, unit=None)
```

Both take keyword arguments only.

- `name` identifies the app. It uses letters, digits, `_`, `.` and `-`.
- `inputs` binds every declared label to a query, a named stream such as
  `aq.Stream.from_source("source", "name")`, or another app's output,
  `upstream.output("port")`. See [App inputs](inputs.md).
- `for_each` is a query whose last node is the entity or measurement each
  instance is for. Without it, the app has one instance. See
  [Scopes](inputs.md#scopes).
- `parameters` holds constants for every instance, and `scope_parameters`
  maps a scope's URI to values that override them for that instance. Both
  must be JSON. A changed parameter recalculates the history of the instances
  it reaches.
- A canonical's `measurement` is a query with one measurement, or an earlier
  canonical's `output()`. Each stream it matches is its own instance, and
  `unit` converts every stream to that unit first.

## Windows

Window declarations take durations as strings of `<integer><unit>` terms, such
as `"5m"` or `"1h30m"`, or as `datetime.timedelta` values. The units are `us`,
`ms`, `s`, `m` (minutes), `h` and `d`, each at most once and largest first;
months and years are not durations. An origin is a timestamp: a `datetime`, an
ISO string, or UTC nanoseconds, with the Unix epoch as the default.

`aq.Pointwise()` supplies the readings at one timestamp and emits there.
Readings of different streams are not forward-filled to each other's times.

`aq.FixedBucket(width, origin=0)` supplies a half-open bucket and emits at its
start for scalar results. Timestamped rows keep their own timestamps within
the bucket. Results can change as new readings or corrections arrive.

`aq.Rolling(lookback, step, lookahead="0s", origin=0)` emits at grid points
`origin + k * step`. At time `t` it reads `[t - lookback, t + lookahead]`,
including both endpoints. A correction repairs every window that reads the
changed time. Empty spans produce no results. Overlapping windows reread their
shared history.

Every input drives the windows: a reading on any input can create or change
one. To read the latest value of a slower input, such as a fitted coefficient,
use a rolling window whose lookback is how old that value may be, and take
its last row in `calculate`.

Apps do not choose arbitrary output timestamps or run on a wall-clock schedule.

## Calculations

`calculate(self, inputs, context)` is a method of a class defined at the top
level of a `.py` file. A sequential app's `calculate` takes a fourth
parameter, `previous`. Classes defined in a function, in another class, in a
REPL or in a notebook cannot be installed. The
[calculation guide](../../how-to/write-soft-sensors.md) walks through writing
one.

The worker builds the class without running `__init__` for each window.
`self` has the class's attributes and methods, and nothing set in one window
reaches the next. An instance's values reach the calculation only through
`context`.

### What a calculation is

Installing captures the whole file that defines the class, the local modules
it imports, and the versions of the installed distributions it imports. That
is the calculation's identity: editing any captured file, or upgrading a
pinned distribution, makes a new identity, and installing it recomputes the
app's history. The running app keeps the captured bytes, so moving or deleting
the originals changes nothing until the next `acquirium reload`.

Imports are read from the file's syntax, so every `import` statement counts,
including those inside methods and the `if __name__ == "__main__":` block:

- Standard-library modules and Acquirium are part of the runtime.
- A module beside the file, a module that no distribution owns (one found
  through `PYTHONPATH`, say), or a distribution installed from a local
  directory is captured as source, and its own imports are followed.
- Any other installed distribution has its version pinned. The worker checks
  the pins when it loads the calculation; after an upgrade, run
  `acquirium reload`.

An import the syntax cannot show, such as `importlib.import_module(name)`, is
not captured. The file is run as a top-level module, so it cannot use relative
imports; its helpers can.

Because the whole file is the identity, the instances can share a file with
the classes, and editing an instance there recomputes the classes' history
too. To keep them apart, declare the instances in another file that imports
the classes, and list that file in `[[transforms]]`.

### Input frames

`inputs` maps each input label to a Polars frame of the window's readings:

| Column | Type | Holds |
| --- | --- | --- |
| `time` | `Datetime("us", "UTC")` | The reading's timestamp |
| `value` | `Float64` | Its number, or null |
| `text` | `String` | Its text, or null |
| `stream` | `String` | The stream reference it was read from |

Each reading has either a `value` or a `text`. A collection input's frame adds
one `String` column per alias of its query, holding the entity or point the
row matched through: with
`tanks.measurement(alias="probe")`, each row carries its `tank` and `probe`
URIs. A bound input with no readings in the window is an empty frame with the
same columns. An alias may not reuse a fixed column name.

### The context

| Key | Holds |
| --- | --- |
| `output_time` | The window's output timestamp |
| `window_start`, `window_end` | The window's half-open bounds |
| `scope` | The instance's scope URI, or the app name without `for_each` |
| `parameters` | `parameters` merged with the scope's `scope_parameters` |

Context timestamps are timezone-aware UTC `datetime` values with microsecond
precision. Fixed-bucket frames preserve nanosecond timestamps. For `Pointwise()`, `output_time` is the readings' timestamp and the
window ends one microsecond after it. For `Rolling()`, `output_time` is the
grid point, and the frames can hold readings before or after it.

### Results

An `aq.Transform` returns a dict with every declared port. Each value is a number,
a string for a text port, or `None`, which clears that window's result.
Acquirium stamps the values at `output_time`.

```python
class Mean(aq.Transform):
    inputs = ("level",)
    outputs = {"mean": aq.Output()}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        return {"mean": inputs["level"]["value"].mean()}
```

A missing or unexpected port fails the calculation, as does a value of the
wrong kind.

For fixed buckets, an ordinary transform can return a Polars DataFrame
on each port, and a canonical transform can return either a frame or a
scalar. A frame with `time` and `value` or `text` keeps its timestamps.
Each timestamp must fall inside the bucket, with at most one row per port
at each time. A single row without a `time` column uses the bucket start.
An empty frame or `None` clears the bucket. Recalculation replaces the
bucket's entire prior output.

For pointwise and rolling canonical transforms, return the cleaned series
as a Polars frame with `time` and `value` or `text`. The row at
`output_time` supplies the canonical reading for that window.

To run one canonical instance per physical stream, construct the instance
with `scope_by_stream=True`. Streams that share a measurement point then
get separate calculations.

For high-volume non-sequential fixed-bucket transforms, a class may also
define `calculate_batch(self, readings, context)` (on `CanonicalTransform`)
or `calculate_batch(self, inputs, context)` (on `Transform`). The worker
passes every window's rows in one Polars DataFrame with a `window` column so
expressions such as `.over("window")` can compute many buckets in a single
call; return frames with `window`, `time`, `value`, and optional `text`.
Any exception, validation error, unit conversion, or collection alias falls
back automatically to per-window `calculate()`.

Calculations use only their inputs and context. Do not query the live graph,
fetch other history, or depend on wall-clock time. Results must not depend on
process lifetime or call order; mutable globals are not calculation state.

### Sequential calculations

A `calculate` with a fourth parameter, `previous`, runs its windows in time
order, one instance at a time. `previous.output_time` is the latest earlier
window that returned values, or `None` before the first, and
`previous.value(port, default=None)` is what it returned on `port`. Those
returned values are the calculation's state: whatever it carries forward, it
returns. A repair continues until the state and outputs stop changing.

```python
class RunningTotal(aq.Transform):
    inputs = ("flow",)
    outputs = {"total": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context, previous):
        return {"total": previous.value("total", 0.0) + inputs["flow"]["value"].sum()}
```

To restart state each day, compare `previous.output_time.date()` with
`context["output_time"].date()`. The
[membrane-monitoring example](https://github.com/DataDrivenCPS/acquirium/tree/main/examples/membrane_monitoring)
uses sequential apps for drift detection and parameter estimation, and the
[daily flow totalizer](https://github.com/DataDrivenCPS/acquirium/blob/main/examples/soft_sensors/flow_totalizer.py)
carries its previous rate on a second port.

For diagrams connecting scopes, windows, timestamps, and calls, see
[Soft sensor inputs](../../explanation/soft-sensor-inputs.md).

---
title: Transform classes, instances, windows, and calculations
---

## Classes and instances

A transform has two parts. The class defines the calculation: its input labels,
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
instance. See [Installing transforms](deploying.md).

A declaration builds its queries with `aq.Query()`, which has no client. Text
such as `"pump"` or `quantity_kind="power"` is resolved when the server
installs the transform and when your client resolves a proposal for
`client.scopes`, `client.simulate` or `client.preview`.

### Class attributes

| Attribute | Holds |
| --- | --- |
| `inputs` | A tuple of input labels. Each reads exactly one stream per instance |
| `collection_inputs` | A tuple of labels that read any number of streams, at least one |
| `outputs` | `{port: aq.Output()}`; each window returns a result for every port |
| `window` | `aq.Pointwise()`, `aq.FixedBucket(...)` or `aq.Rolling(...)` |

An `aq.CanonicalTransform` sets only `window`, and defines `calculate(self, readings,
context)`. See [Canonical measurements](outputs.md#canonical-measurements).

### Instance arguments

```python
Transform(name, inputs, for_each=None, parameters={}, scope_parameters={},
          active_from=None, active_until=None, scope_active={})
CanonicalTransform(name, measurement, parameters={}, scope_parameters={}, unit=None)
```

Both take keyword arguments only.

- `name` identifies the transform. It uses letters, digits, `_`, `.` and `-`.
- `inputs` binds every declared label to a query, a named stream such as
  `aq.Stream.from_source("source", "name")`, or another transform's output,
  `upstream.output("port")`. See [Transform inputs](inputs.md).
- `for_each` is a query whose last node is the entity or measurement each
  instance is for. Without it, the transform has one instance. See
  [Scopes](inputs.md#scopes).
- `parameters` holds constants for every instance, and `scope_parameters`
  maps a scope's URI to values that override them for that instance. Both
  must be JSON. A changed parameter recalculates the history of the instances
  it reaches.
- `active_from` and `active_until` limit every instance to the windows with
  anchors in `[active_from, active_until)`. See [Active bounds](#active-bounds).
  `scope_active` maps a scope's URI to `{"active_from": ..., "active_until":
  ...}`, overriding either bound for that instance; `None` opens that end.
- A canonical's `measurement` is a query with one measurement, or an earlier
  canonical's `output()`. Each stream it matches is its own instance, and
  `unit` converts every stream to that unit first.

### Active bounds

`active_from` and `active_until` are absolute times: an ISO string (UTC unless
it names an offset), a `datetime`, or UTC nanoseconds. Relative text such as
`"30 days ago"` is refused. Leave a bound out for an open end; with both, the
end must come after the start.

A window runs only when its anchor falls in the bounds. The bounds do
not move the grid: a rolling or bucket window keeps its origin and step, so a
start between two grid points admits the next one. A window inside the bounds
reads its whole lookback and lookahead, including readings before
`active_from`, so the first daily score of a 30-day model trains on the 30
days before the start. A sequential transform starts from no `previous`
result at its first active window.

The same rule holds for the first build, new readings, corrections and
restarts: a correction that only inactive windows read recalculates nothing.
Changing the bounds on reload calculates the windows that become active and
removes the results of those that no longer are. The others keep their
results, unless the transform is sequential, whose later results follow the
new start. `preview` and `reload --dry-run` list the change, and inspection
shows each instance's bounds. A canonical transform takes no bounds, since it
stands in for its measurement for every reader.

The [building PCA walkthrough](../../how-to/simulate-transforms.md) scores
one day of a two-year archive this way.

## Offline simulation

`Transform.simulate(*, inputs, scope=None, parameters=None, ranges=None)`
is an inherited class method. Call it on your subclass, including one
defined in a notebook. It requires no declaration instance, client, graph
or database. Supply the calculation's units and any history or look-ahead
it needs. Use [`client.simulate`](../client/transforms.md#simulate) when
you need stored readings, graph aliases or automatic unit conversion.

`inputs` maps every declared label to local readings. Each frame can
independently be a pandas or Polars DataFrame. Use a `time` column, or
a named or unnamed pandas `DatetimeIndex` if no such column exists.
An explicit column always wins. Missing or invalid timestamps are errors.

| Input | Form | Stream identity |
| --- | --- | --- |
| Ordinary | One frame with `value` or `text` | Optional `stream` column, defaulting to the label |
| Collection, long | One frame with `stream` and `value` or `text` | Each row's `stream` |
| Collection, wide | One frame with a column per sensor | Column name |
| Collection, mapping | `{stream: frame}`, each frame with `value` or `text` | Dictionary key |

Use a long frame or a mapping if sensor names such as `stream`, `value`
or `text` would be ambiguous. Supply one of `value` or `text` per reading.
As on ingestion, numeric values and text fault codes can share a stream.
For example, a pandas `value` column can contain both `2.5` and `"FAULT"`.
Use `text` for a string such as `"2.5"` that must stay text. Missing cells
contribute no observations. Each sensor keeps its own timestamps.
Acquirium neither fills gaps nor resamples the series.

Naive datetimes and ISO 8601 strings without offsets mean UTC. Aware
timestamps are converted to UTC. Integers always mean UTC nanoseconds.
Supply readings in any order. Within a label the last supplied observation
wins for each stream and normalized instant. Frames reach `calculate` in
stream and time order, with typed nulls in the unused value column.

`context["scope"]` defaults to the class name. Pass one nonempty string
to set it explicitly. `parameters` supplies the complete JSON-compatible
parameter mapping for this trial, defaulting to an empty mapping.
For `aq.CanonicalTransform` use `inputs={"measurement": frame}` and read
the `"canonical"` port.

Both simulation methods use the per-window `calculate` adapter for
independent calculations. A deployment's optional `calculate_batch`
optimization must implement the same calculation. A sequential method
requiring `previous` cannot be simulated. A calculation or invalid result
stops the trial on the first failing window, with a
[range to replay](../../how-to/simulate-transforms.md#isolate-a-failing-window).

The return value is a dictionary of Polars DataFrames keyed by output
port, including ports with no rows. Each is sorted by `time`
(`Datetime("ns", "UTC")`) and has `value` (`Float64`) and `text`
(`String`) columns. An observation has just one populated value column.
A `None` result contributes no row. Local frames are normalized in memory,
so allow space for your inputs, their normalized form, the calculation
and the final results.

### Selecting windows

Both simulation methods interpret `ranges` like recomputation. Each
`(start, end)` selects anchors in `[start, end)`. Endpoints accept the
same UTC representations as readings. Use `None` for either open end.
Omit `ranges` for all eligible windows. An empty list, an empty interval
or a reversed interval is an error. Touching and overlapping ranges merge.
Gaps remain gaps.

A selected window gets its usual boundaries, including history outside
the selection. A fixed bucket owns its whole body, even if the range
ends inside it. A window exists when any input has a reading in its
[read interval](#windows). Partial coverage alone never discards a
window. Decide in `calculate` whether to return a result.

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
changed time. Empty spans produce no results. Overlapping windows use the
same observations wherever their spans overlap.

Every input drives the windows: a reading on any input can create or change
one. To read the latest value of a slower input, such as a fitted coefficient,
use a rolling window whose lookback is how old that value may be, and take
its last row in `calculate`.

Transforms do not choose arbitrary output timestamps or run on a wall-clock schedule.

## Calculations

For deployment, define `calculate(self, inputs, context)` on a class at the
top level of a `.py` file. A sequential transform's `calculate` takes a fourth
parameter, `previous`. Classes defined in a function, in another class, in a
REPL or in a notebook can be simulated locally but cannot be installed. The
[calculation guide](../../how-to/write-soft-sensors.md) walks through writing
one.

The worker builds the class without running `__init__` for each window.
`self` has the class's attributes and methods, and nothing set in one window
reaches the next. An instance's values reach the calculation only through
`context`.

### What a calculation is

Installing captures the whole file that defines the class and the local
modules it imports. That bundle is what the worker runs, byte for byte, so
moving or deleting the originals changes nothing until the next
`acquirium reload`.

Imports are read from the file's syntax, so every `import` statement counts,
including those inside methods and the `if __name__ == "__main__":` block:

- Standard-library modules and Acquirium are part of the runtime.
- A module beside the file, a module that no distribution owns (one found
  through `PYTHONPATH`, say), or a distribution installed from a local
  directory is captured as source, and its own imports are followed.
- Any other installed distribution must be installed where the server runs.

The calculation's identity is narrower than the bundle: the definitions the
class uses, and the versions of the libraries they use. Starting from the
class, Acquirium follows every name its code reads to the statement that
defines it, in the file or in a captured module, and on through what that
definition reads: functions, classes, constants, and names bound by
`import` or `from ... import ... as ...`, at the top of a module or inside a
method. A library a definition uses is identified by its installed version,
which the worker checks when it loads the calculation; after an upgrade, run
`acquirium reload`.

The worker checks its Python version, Polars, PyArrow, relevant library
versions and installed Acquirium source. A CLI-only upgrade can reuse
calculations limited to the supported declaration classes. Other package
calls and dynamic lookups also pin the Acquirium version. Restart after
changing installed packages. Preview the first reload after upgrading
because a runtime change may require a rebuild.

Code that runs as a module loads counts more widely, since it can change
what other definitions hold:

- Statements that do more than define names, such as a configuration call,
  a loop or an `if`, count for every transform that loads the module. Only
  an `if __name__ == "__main__":` block without `else` is left out, since a
  worker never runs the file as `__main__`.
- A definition whose value, class body, decorators or default arguments
  call code of the bundle, pass an object of it to a call, or store into
  one, counts for every transform that reads something that code can
  reach. `other = X.append(2)` counts wherever `X` is read, and a
  decorator that registers functions counts wherever its registry is read.
  Library calls, such as `aq.FixedBucket("1h")` or `np.array(WEIGHTS)`, are
  assumed to change only the arguments they are given, and declaring an
  instance such as `Cleaning(name=..., for_each=...)` counts for nothing
  unless the class defines `__init__` or a similar hook.
- A library imported but never read, for what importing it does
  (registering a plugin, say), is pinned for every transform that loads the
  module.

Definitions are compared by their syntax, so comments, blank lines and
formatting change nothing, while renaming a local variable or rewriting an
expression is a new calculation. Moving a definition changes nothing while
each name it uses is defined once and nothing it depends on runs code that
reaches the bundle as the module loads. Otherwise order can change a result
(`X = 1`, `VALUE = X`, `X = 2`), so the transform's statements count in the
order they run, and a dry run shows `(statement order)` when only the order
changed. Installing a
new calculation recomputes the transform's history. Installing the same
calculation keeps the transform as it was installed, even when other parts of
its file or helpers changed: unrelated transforms in one file keep their
results across an edit, a restart, and corrections to old readings.

When the code does not show which definition it uses, Acquirium counts more:

- Looking a helper up by name (`getattr(helpers, name)`), passing a module
  around, or `from helpers import *` counts the whole module.
- `globals()`, `eval` or `exec` count the whole module that uses them.
- `importlib.import_module("scoring")` with a literal name is followed like
  an `import` statement. With a computed name, installing fails, since no
  capture can know which module it loads: import the module with an import
  statement instead.

A dry run lists the modules counted whole, and why.

Acquirium does not run the code to find what it uses. State that a
library call made from a definition changes inside the library, or that one
library changes in another, is not followed; make such calls statements of
their own (`np.seterr(all="ignore")`), which count for every transform. The file is run as a top-level module, so it cannot use relative
imports; its helpers can.

### Input frames

`inputs` maps each input label to a Polars frame of the window's readings:

| Column | Type | Holds |
| --- | --- | --- |
| `time` | `Datetime("us", "UTC")`, `"ns"` in fixed buckets | The reading's timestamp |
| `value` | `Float64` | Its number, or null |
| `text` | `String` | Its text, or null |
| `stream` | `String` | The stream reference it was read from |

Each reading has either a `value` or a `text`. Pointwise and rolling
calculations require microsecond-aligned readings. A collection bound by a query adds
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
| `scope` | The instance's scope URI, or the transform name without `for_each` |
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
`context["output_time"].date()`. On the first call, check whether the previous timestamp is available.

In `examples/membrane_monitoring`, run `uv run --locked python run.py`
to see how a sequential estimate changes after a late reading and how
deleting that reading restores the original results. The daily volume
calculation in `examples/soft_sensors/flow_totalizer.py` carries both the
previous flow rate and the accumulated volume.

For diagrams connecting scopes, windows, timestamps, and calls, see
[Soft sensor inputs](../../explanation/soft-sensor-inputs.md).

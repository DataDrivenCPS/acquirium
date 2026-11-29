---
title: App declarations, windows, and functions
---

## Windows

Window declarations take durations as strings of `<integer><unit>` terms, such
as `"5m"` or `"1h30m"`, or as `datetime.timedelta` values. The units are `us`,
`ms`, `s`, `m` (minutes), `h` and `d`, each at most once and largest first;
months and years are not durations. An origin is a timestamp: a `datetime`, an ISO string, or
UTC nanoseconds, with the Unix epoch as the default. In a Python function's
context, durations are `datetime.timedelta` values and timestamps are
timezone-aware UTC `datetime` values.

`Pointwise()` supplies readings at one timestamp and emits there. It is the
default. Asynchronous streams are not automatically forward-filled.

`FixedBucket(width, origin=0)` supplies a half-open bucket and emits at its
start. Results can change before or after the bucket ends; there is no wait for
wall-clock completion.

`Rolling(lookback, step, lookahead="0s", origin=0)` emits at grid points
`origin + k * step`. At time `t` it reads `[t - lookback, t + lookahead]`, including
both endpoints. A correction repairs every window that reads the changed time.
Empty spans produce no results. Overlapping windows reread their shared history.

Apps do not choose arbitrary output timestamps or run on a wall-clock schedule.

## Python functions

`PythonFunction.from_file(path, entrypoint, *, batch=False, sequential=False, helpers=None, dependencies=())`
pins a function's file content. The entrypoint has signature `function(frame, context)`.
The [calculation guide](../../how-to/write-soft-sensors.md#python-functions) walks through one.

Pass `helpers={"calibration": "calibration.py"}` to capture a standalone
helper imported as `import calibration`. The helper source is retained with
the calculation and each app uses its own captured version. Redeploy with a
new declaration to pick up helper edits. Pass `dependencies=("your-library",)`
to record additional installed distribution versions. The worker checks these
alongside the interpreter and standard calculation dependencies. If it reports
a runtime mismatch, redeploy the app to accept the current runtime.

For diagrams connecting stream groups, windows, timestamps, and function calls,
see [Soft sensor inputs](../../explanation/soft-sensor-inputs.md).

### Dataframe type

The first parameter's annotation selects the input dataframe:

- `frame: pandas.DataFrame`: pandas 2.x, with Arrow-backed columns.
- `frame: polars.DataFrame`: Polars.
- No annotation: Polars.

Imports such as `import pandas as pd`, aliases, string annotations, and
`from __future__ import annotations` work. Acquirium resolves the annotation
once when a worker loads the function. Other frame annotations are rejected.
Deployment syntax stays the same.

pandas inputs use `table.to_pandas(types_mapper=pd.ArrowDtype)`. Numeric, text,
and timestamp columns retain Arrow storage and nulls. Numeric nulls appear as
`pd.NA`; timestamps have dtype `timestamp[us, tz=UTC][pyarrow]`. Context
timestamps remain Python datetimes. pandas operations may allocate new buffers
or convert individual columns; Arrow-backed input does not guarantee that
every pandas operation is zero-copy.

During a calculation, `empty` and `previous_outputs` use the selected
library. A returned pandas missing scalar, such as `pd.NA`, clears the port
like `None`.
`emit_windows` accepts either library and returns that same
kind of dataframe. Outside a calculation, helpers default to Polars.

An app may return pandas or Polars dataframes, including different types on
different output ports. Return timestamps in a `time` column; use
`reset_index()` when a pandas result has a time index. Apps using different
libraries can feed each other. The [turbidity tutorial](../../tutorials/turbidity.md#cleaning-steps)
uses a pandas cleaner followed by a Polars alarm.

### Inputs and outputs

The input frame has `input`, `stream`, `time`,
`value`, `text`, and JSON `context` columns. Each reading has either a
numeric `value` or `text`. Selected graph columns are strings in the row context.

`time` is the input sample's timestamp, in UTC microseconds. In Polars its
type is `Datetime("us", "UTC")`; in pandas it is an Arrow timestamp column.
It is the timestamp supplied when the sample was inserted. `input` is the
row's [input name](#inputs), and `stream` identifies the input stream.

The function's context describes the calculation. `output_time` is its output
timestamp; `window_start` and `window_end` bound the window. `parameters`
holds the group key and configured parameter values, and `operator` holds its declaration,
including `operator["window"]`.

`context["operator"]["outputs"]` maps each declared output name to its full
stream URI for the current group. Acquirium routes the function's results to
those streams by output name.

Context timestamps are timezone-aware Python datetimes. Function timestamps
and window declarations must align to microseconds; finer values are rejected
without rounding. All context window bounds are half-open: start included,
end excluded. For a pointwise window, the end is one microsecond after its
timestamp. For a rolling window, it is one microsecond after the last included
timestamp.

Within `operator["window"]`, `width`, `lookback`, `lookahead`, and `step` are
timedeltas; `origin` is a UTC datetime. Input validity and span bounds are UTC
datetimes, with `None` for an unbounded validity interval. As-of ages in
`operator["as_of"]` are timedeltas. The app declaration and deployment reports
retain the engine's integer representation.

For `Pointwise()`, `output_time` is the input timestamp. For `Rolling()`, it is
the output's grid point, and the frame can contain samples before or after
that point, as allowed by the declared window.

Context also lists the declared inputs, including those with no readings. Each
input's `span_start` and `span_end` describe the part of the window it
covers, as a half-open span.

Return a mapping keyed by output port. A per-window function can return a
number or string at `context["output_time"]`. Return `None` or omit a port to
clear its result for that window.

```python
def mean(frame, context):
    return {"mean": frame["value"].mean()}
```

Return a dataframe when the result needs multiple rows or explicit timestamps.
Batch functions always return dataframes. The types below are Polars types.
Pandas frames use equivalent Arrow types or compatible numeric and
timezone-aware datetime types.

| Column | Type |
| --- | --- |
| `time` | `Datetime("us", "UTC")` |
| `value` | `Float64` |
| `text` | `String` |

Numeric results set `value` and may omit `text`. Use finite numbers.
`acquirium.functions.empty()` builds an empty frame. Return the complete
result for the window, including unchanged rows.

Functions use only their declared inputs and frozen context. Do not query the
live graph, fetch undeclared history, or depend on wall-clock time. Results must
be independent of process lifetime and invocation order; mutable globals are
not persistent calculation state.

### Batch functions

With `batch=True`, one call receives a batch of affected windows. The frame gains a
`output_time` UTC datetime column, and `context["windows"]` lists their contexts,
including empty windows. A reading shared by overlapping windows appears once
per window.

```python
import polars as pl
from acquirium.functions import emit_windows

def bucket_mean(frame, context):
    means = frame.group_by("output_time").agg(pl.col("value").mean())
    return {"mean": emit_windows(means)}
```

`emit_windows` accepts `output_time` and `value` or `text` columns.
Omitting a window removes its old result. A row at an undeclared window timestamp
fails the computation. Switching batch mode recalculates the app's history. The
[bulk-ingest example](https://github.com/DataDrivenCPS/acquirium/tree/main/examples/bulk_ingest) compares both modes.

### Sequential functions

With `sequential=True`, the function runs in time order, once per window.
`context["previous"]` holds the latest earlier output window's `output_time`
and the latest reading on each port from that window. Store any input values
needed by a later window on an output port.

`acquirium.functions.previous_value(context, port, default)` reads an earlier output.
`acquirium.functions.same_period(context, width)` takes a positive
`datetime.timedelta` and helps restart state at period boundaries. A repair
continues until state and outputs stop changing.
`batch=True` does not apply to sequential functions. The
[membrane-monitoring example](https://github.com/DataDrivenCPS/acquirium/tree/main/examples/membrane_monitoring)
uses this interface for drift detection and parameter estimation.
The [daily flow totalizer](https://github.com/DataDrivenCPS/acquirium/blob/main/examples/soft_sensors/transforms.py)
stores the previous rate on a second port and uses it to integrate the next
interval. It restarts the carried volume at each UTC day boundary.

### As-of inputs

`Selection(..., as_of=max_age)` reads each selected stream's latest reading
at or before the window timestamp, no older than the maximum age, such as
`pd.Timedelta("2h")`. It retains
that reading's own `time`. `outputs_of` accepts the same argument.

An as-of input creates no windows; other inputs determine when to calculate.
A correction repairs the windows that read the value, up to its next reading or
maximum age. All selections of one input must use the same age. Changing it
recalculates history.

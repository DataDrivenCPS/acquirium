---
title: Derived stream updates
---

For an illustrated walkthrough of scopes, time windows, and input frames, see
[Soft sensor inputs](soft-sensor-inputs.md).

Most derived data in a treatment plant is computed once and then quietly goes
stale. Someone exports a month of readings, averages them in a spreadsheet, and
shares the file. When two lab readings are corrected a week later, the
spreadsheet still holds the old average.

An Acquirium transform describes a relationship that should always hold—for
example, *this stream is the one-minute mean of those readings*—rather than a
one-off calculation. Acquirium keeps that relationship true as inputs arrive,
change, or are deleted, including in the past.

## Recalculation after input changes

Recomputing an entire archive on every write would be wasteful. A transform's
window determines which results a changed reading can reach:

- `Pointwise()` reads one timestamp, so a reading affects only that timestamp.
- `FixedBucket(...)` reads one bucket, so only that bucket recalculates.
- `Rolling(...)` reads a span around each output step, so a reading affects
  every window whose span covers it.

Revised outputs flow downstream under the same rule: two late readings change
one minute of a cleaned stream, which recalculates only the downstream alarm
windows covering that minute. Unrelated scopes and time ranges stay untouched.

This is why transforms cannot emit at arbitrary timestamps or run on a
wall-clock schedule. For timer-driven work that reads current data and saves its
own state without historical replay, use an [actor](../reference/actors.md).

## Canonical measurements

A cleaner written as `aq.CanonicalTransform` continues the identity of the
measurement its query selects, keeping its quantity kind and (unless `unit=`
converts it) its unit. Chaining a second canonical extends the same measurement
further, with one final stage.

Normal reads and downstream transforms see that final stage automatically, even
when a query names an earlier transform. Each canonical stage reads the stage
directly before it; use `view("raw")` for the original readings, `view("exact")`
for a named stage, or `upstream.output()` inside a configuration.

A canonical result replaces the underlying sample at its output time—a filtered
reading stays absent and does not fall back to raw data. The active plan records
the chain so historical reads see that epoch's chain and values. If the final
stage fails, its last successful outputs stay visible with stale status rather
than silently falling back. See
[Canonical measurements](../reference/transforms/outputs.md#canonical-measurements).

## Classes, instances, and plant-model changes

A transform class defines *what* to calculate (inputs, outputs, window,
`calculate`). An instance binds it to *where* in the plant (`for_each` scopes
and input queries). Scoped by tank, one transform creates one instance and one
set of output streams per tank, keyed by transform name, scope, and port rather
than by individual input stream URIs.

Whenever the plant model changes, the server re-evaluates those queries:

- A new tank gains an instance automatically.
- An instance whose single-stream input matches nothing waits; matching
  multiple streams is an error unless declared in `collection_inputs`.
- Adding a second probe to a tank adds it to the collection input and
  recalculates the tank while keeping the same output stream identity.

Scope membership follows the **current** plant model across stored history.
Moving a probe to another tank recalculates both tanks as if the probe had
always belonged there—right when fixing a model error, wrong if the probe
physically moved on a specific date.

## Repeatability and code capture

Because late corrections can revisit weeks-old data at any time, `calculate`
must depend only on its `inputs` and `context`. Workers construct the class
without calling `__init__`, and nothing saved on `self` carries between calls.
Do not query the live graph, read files that may change, or rely on wall-clock
time or globals.

When a transform is installed, Acquirium captures its file, imported local
modules, and library versions. Editing files on disk leaves running calculations
alone until `acquirium reload`, which recomputes history only for transforms
whose tracked definitions changed. For trying changes without writing anything,
see [Try a transform before deployment](../how-to/simulate-transforms.md); for
configuration and reload behavior, see
[Installing transforms](../reference/transforms/deploying.md).

## Published snapshots and failure recovery

Source writes can become visible before downstream calculations finish. Each
published snapshot has an `epoch`, and `evaluated` tracks how far live evaluation
has progressed. To wait for derived results after a write, pass its receipt or
result to [`acq.wait`](../reference/client/transforms.md#wait-for-a-write).

If a calculation fails, Acquirium keeps its last successful outputs and holds
downstream consumers while unrelated branches and raw writes continue. The
failure and retained values survive restarts. After reloading fixed code or
calling `retry_engine()`, Acquirium catches up on changes that arrived while the
branch was blocked and clears the failure.

[Escapement core](escapement-core.md) explains how plans, epochs, and restarts
work in the storage engine.

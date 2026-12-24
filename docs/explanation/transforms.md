---
title: Derived stream updates
---

For an illustrated introduction to scopes, time windows, and the frames a
transform's `calculate` receives, see [Soft sensor inputs](soft-sensor-inputs.md).

Most derived data in a treatment plant is computed once and then quietly goes
stale. Someone exports a month of turbidity, averages it in a spreadsheet, and
emails the result. A week later the lab corrects two readings, and the
spreadsheet still holds the old average. Nobody knows which reports used it.

Acquirium takes a different approach. A transform does not describe a computation
to run once. It describes a relationship that should always hold: *this stream
is the one-minute mean of those readings*. Acquirium's job is to keep that
relationship true as the inputs change, including when they change in the
past.

## Recalculation after input changes

When a reading arrives or is corrected, recomputing everything would be
correct but wasteful. The transform's window says exactly which results a reading can
affect. A pointwise calculation reads one timestamp, so a reading changes only
the result at its own timestamp. A one-minute bucket reads one minute, so only
that minute's result changes. A rolling window reads a span of time, so a
reading changes every window whose span covers it, which can mean several
results at later timestamps.

Those revised results are inputs to any transform downstream, and the same rule
applies there. For example, two late
readings change one minute of the clean stream, which changes every window of
the sustained alarm whose fifteen minutes include it. Nothing else is
recomputed.

This is also why transforms cannot choose arbitrary output timestamps or run on a
clock. If a transform could emit whenever it liked, there would be no way to know
which of its results a given reading had influenced.

## Canonical measurements

A cleaner written as an `aq.CanonicalTransform` does not describe a new measurement.
Its output continues the identity of the measurement its query selects, with
that measurement's quantity kind and, unless it converts it, unit. A second
canonical that names the first as its measurement continues the identity
further. Each stage has at most one successor, so the chain has one last
stage.

Measurement reads select that last stage, even when the query names an
earlier stage's transform, such as `.measurement(transform="clean")`. `view("raw")`
selects the original readings, and `view("exact")` the stage the query
names.

Transform inputs follow the same authority. An alarm whose query matches a filter's
turbidity reads the last stage, so adding a stage moves the alarm to it and
recalculates its history. The stage being cleaned is the exception: a
canonical reads exactly the stage before it, which keeps each stage's place in
the chain explicit. A transform that needs the original readings or one particular
stage asks for `view("raw")`, names that stage's transform with `view("exact")`,
or reads it with `upstream.output()`.

A canonical is a complete maintained result. A filtered reading stays absent;
an empty result does not reveal the original value underneath. Each call
returns its calculated series, and Acquirium keeps the row at that
call's output time. The window rules still determine which results a late
reading repairs.

The active plan records the chain. A historical read uses that epoch's chain
as well as its values. If the last stage fails, its last successful values
remain stale. A new stage that has never succeeded has no values; it does not
silently fall back to an earlier stage. See
[canonical measurements](../reference/transforms/outputs.md#canonical-measurements).

## Classes, instances, and scopes

A transform separates what it calculates from where. The class holds the
calculation: its input labels, outputs, window and `calculate`. An instance
binds it to the plant: `for_each` is a query whose matches are the scopes,
and each input label is bound to a query whose rows belong to the scope they
match through. Scoped by tank, a transform has one instance per tank, each with its
own output stream. That output's identity comes from the transform's name, the
scope and the output port, and not from the particular streams that happen to
match.

The server runs the queries again whenever the plant model changes. A new
tank gains an instance without anyone editing the declaration.
An instance whose input matches nothing waits; one whose single-stream input
matches several streams is an error, because choosing one of them silently
would make the result depend on the order of a query. A collection input
reads every match and lets the calculation combine them.

So when someone adds a second temperature probe to a tank, a collection input
gains a stream, the tank's results are recomputed, and its output stream
keeps the same identity. Transforms downstream that read it never notice the change,
and neither do the queries that find it.

Scope membership follows the plant model as it is now, across the whole stored
history. If a probe is moved to another tank in the model, both tanks are
recomputed as though the probe had always belonged to its new tank. That is the
right answer when the model was wrong. It is the wrong answer when the probe
really moved on a particular date, and Acquirium has no way yet to record a
move that takes effect only from a point in time.

## Calculation repeatability

Because a correction can reach back weeks, a transform's `calculate` may run again
on old data at any time, and it must produce the same result for the same
inputs. That rules out anything it could observe that is not part of its
input: the current time, a file that may have changed, a live web service, a
global variable left over from an earlier call. The worker builds the class
without running `__init__`, so nothing set on `self` carries from one window
to the next. Everything a calculation needs arrives in its frames and its
context.

The same reasoning applies to the code itself. When the server installs a
transform, Acquirium captures the class's whole file, the local modules it imports,
and the versions of the libraries it uses. Editing the original file leaves
the running calculation unchanged. Reloading after an edit recomputes the
affected history when a definition the calculation uses has changed.

## Trying a calculation

A [simulation](../how-to/simulate-transforms.md) uses the same calculation
adapter. The proposed class runs in the analyst's Python process. A trial
on local frames has no server dependency. With stored readings, the
server resolves one scope and sends just the input spans those windows
need. The client reads each shared stretch of history once and keeps it
until the last window that needs it.

An optional comparison reads stored output from that same snapshot.
A correction published partway through a trial cannot change which
readings later windows see. The trial publishes nothing. To repair
installed history, request recomputation of the installed transform.

## Installation from configuration

The configuration's `[[transforms]]` entries are the only way to install transforms, and
a reload installs exactly what they list. Every server start and every reload
builds the same set from the same files, so the running transforms are never the
sum of whatever earlier sessions happened to deploy. The server publishes the transform plan as a unit and then reconciles
actor processes. See [installation outcomes](../reference/transforms/deploying.md#installation-outcomes)
for the changes that can survive a failed reload.

## Published snapshots and failure recovery

A source correction can be visible before the average and alarm that use it.
The snapshot's `epoch` identifies the published data and `evaluated` tells
you how far live evaluation has progressed. To check a correction,
[wait on its receipt](../reference/client/transforms.md#wait-for-a-write).
Check for held or incomplete windows before comparing results. Earlier
snapshots remain readable within retention.

If a calculation fails, Acquirium retains its last successful outputs and
holds downstream consumers until recovery. Raw readings and independent
branches continue updating. Inspection reports the failure and which
instances are behind. See [transform status](../reference/transforms/deploying.md#transform-status).

After a corrected reload or an explicit retry, Acquirium recomputes the
affected branch from current inputs. It includes changes received while the
branch was blocked and clears the failure status on success. The retained
values and failure status survive restart. See
[recovering from a failed calculation](../how-to/check-deploy-transforms.md#recover-from-a-failed-calculation).

A failure to commit the database still stops publication: no part of an epoch
can become visible without a successful transaction.

[Escapement core](escapement-core.md) describes how the engine implements all
this: how installed transforms become plans, how epochs commit, and what happens on
restart.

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
applies there. In the [turbidity tutorial](../tutorials/turbidity.md), two late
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

Reads and transform inputs select that last stage however they name the
measurement, so adding a stage reaches every reader without editing them. An
alarm on a filter's turbidity moves to the new stage and recalculates its
history. The stage being cleaned is the exception: a canonical reads exactly
the stage before it, which keeps each stage's place in the chain explicit.

A canonical is a complete maintained result. A filtered reading stays absent
rather than revealing the original underneath, and a new stage whose
calculation has never succeeded has no values rather than silently falling
back to an earlier stage. The
active plan records the chain, so a historical read uses that epoch's chain as
well as its values. [Canonical measurements](../reference/transforms/outputs.md#canonical-measurements)
describes the chain and the views that read other stages.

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

The same reasoning applies to the code itself. Installing captures the
calculation's code and library versions, so editing the original file leaves
the running calculation unchanged until a reload, which then recomputes the
transform's history with the new code. See
[What a calculation is](../reference/transforms/transform-class.md#what-a-calculation-is).

## Installation from configuration

The configuration's `[[transforms]]` entries are the only way to install transforms, and
a reload installs exactly what they list. Every server start and every reload
builds the same set from the same files, so the running transforms are never the
sum of whatever earlier sessions happened to deploy. A reload is all or
nothing: a broken entry leaves the installed transforms as they were. To try a
change against the live plant model first, `client.preview` reports what an
instance would bind and recompute without installing it.

## Published snapshots and failure recovery

A correction to a source reading becomes visible as soon as it is published,
in a snapshot called an epoch. Escapement then recalculates the results that
read it in the background and publishes them in a later epoch. For a healthy
chain, the average and its alarm update in the same pass, a fraction of a
second after the correction. Every epoch says which source epoch its derived
results reflect, so a reader can compare like with like.

Earlier snapshots stay readable for the configured `retention`, 30 days by
default. That is what lets you look at an alarm as it
was when someone acted on it, even after later data withdrew it.

If a calculation fails, Acquirium retains its last successful outputs and
holds the transforms downstream of it, rather than let them
calculate on results it knows are wrong. Raw readings and independent branches
continue updating. Recovery recomputes the held branch from current inputs,
so nothing received while it was held is lost. See
[failure and recovery](../reference/transforms/deploying.md#failure-and-recovery)
for the statuses and how to retry.

A failure to commit the database still stops publication: no part of an epoch
can become visible without a successful transaction.

[Escapement core](escapement-core.md) describes how the engine implements all
this: how installed transforms become plans, how writes and results publish,
and what happens on restart.

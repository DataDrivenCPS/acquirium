---
title: Soft sensor inputs
---

We have two tanks, each with two temperature probes. We want to calculate the
mean and peak temperature for each tank.

```text
selected streams     one instance per tank   calculate            output streams

probe A1 ─┐
          ├────────► tank A ──────────► calculate(inputs, context)
probe A2 ─┘                                                      │
                                                          ┌─────┴─────┐
                                                          ▼           ▼
                                                       A mean       A peak

probe B1 ─┐
          ├────────► tank B ──────────► calculate(inputs, context)
probe B2 ─┘                                                      │
                                                          ┌─────┴─────┐
                                                          ▼           ▼
                                                       B mean       B peak
```

First we define this calculation. Then we insert a delayed reading and trace
its effect on the results.

## Input stream selection

Each probe writes readings in degrees Celsius to its own stream.
A reading's sample timestamp is the time that reading represents.

```text
                  tanks and temperature probes

       ┌──────────────────┐           ┌──────────────────┐
       │      Tank A      │           │      Tank B      │
       │                  │           │                  │
       │  probe A1   A2   │           │  probe B1   B2   │
       └─────┬────────┬───┘           └─────┬────────┬───┘
             │        │                     │        │
             ▼        ▼                     ▼        ▼
          stream   stream                stream   stream
            A1       A2                    B1       B2
```

These queries find the tanks and each tank's raw temperature measurements:

```python
tanks = aq.Query().entity("https://watermetadata.org/ontology/watr#Tank", alias="tank")
temperatures = tanks.measurement(alias="temperature", label="Raw temperature")
```

`temperatures` matches four stream/tank pairs (with URIs shortened):

| stream | tank |
| --- | --- |
| A1 | A |
| A2 | A |
| B1 | B |
| B2 | B |

With `for_each=tanks`, each tank is a **scope** and gets its own transform
instance: tank A's instance reads A1 and A2, and tank B's reads B1 and B2.

### Transform class and instance

`TankSummary` declares its input label, output ports, and time window. Each tank
has two probes, so `temperature` is listed in `collection_inputs` (a label in
`inputs` requires exactly one stream per scope and fails installation if two
match). Save this as `temperature_transforms.py`:

```python
import acquirium as aq


class TankSummary(aq.Transform):
    collection_inputs = ("temperature",)
    outputs = {"mean": aq.Output(), "peak": aq.Output()}
    window = aq.FixedBucket("1m")  # One non-overlapping minute per result.

    def calculate(self, inputs, context):
        values = inputs["temperature"]["value"].drop_nulls()
        return {"mean": values.mean(), "peak": values.max()}


tanks = aq.Query().entity("https://watermetadata.org/ontology/watr#Tank", alias="tank")
temperatures = tanks.measurement(alias="temperature", label="Raw temperature")
by_tank = TankSummary(
    name="tank-temperature-summary",
    for_each=tanks,
    inputs={"temperature": temperatures},
)
```

Install `by_tank` in `acquirium.toml` (see
[registering streams](../reference/client/streams.md#acquiriumregister_streams)
to link probes to the tank model):

```toml
[[transforms]]
spec = "temperature_transforms.py:by_tank"
```

Run `uv run --locked python run.py` in `examples/soft_sensors` to watch
the two means change when a probe moves to another tank.

Acquirium creates a `mean` stream and a `peak` stream for each tank.
`FixedBucket("1m")` divides each instance's readings into half-open minutes—a
reading exactly at 10:01:00 belongs to the second bucket—and stamps each result
at its bucket start:

```text
                         10:00                  10:01                  10:02
tank A (A1 and A2)        [ one bucket            )[ next bucket         )
tank B (B1 and B2)        [ a separate bucket     )[ next bucket         )
```

On installation, Acquirium evaluates stored history; after each write, it
recalculates only the affected buckets.

## Reading insertion and recalculation

Suppose these readings are already stored (all times January 1, 2026 UTC):

| Probe | Tank | At 10:00:10 | At 10:00:40 | At 10:01:10 |
| --- | --- | ---: | ---: | ---: |
| A1 | A | 20 | 22 | 28 |
| A2 | A | 24 | — | — |
| B1 | B | 30 | 32 | — |
| B2 | B | 34 | 36 | — |

Tank A's 10:00 bucket holds `[20, 22, 24]`, giving a mean of 22 and a peak of
24. A1 at 10:01:10 sits in the 10:01 bucket.

At 10:05, a delayed reading arrives from A2: **26 °C, sampled at 10:00:40**.

```python
# Supply the sample time, even though the reading arrives later.
client.insert_timeseries("input-demo", "a2", [("2026-01-01T10:00:40Z", 26.0)])
```

(`"2026-01-01T03:00:40-07:00"` represents the same UTC instant.)

### Instance, window, and input frame

```text
incoming: A2, 10:00:40, 26 °C
    │
    ├─ stream A2 belongs to tank A's instance
    └─ sample time 10:00:40 falls in [10:00:00, 10:01:00)
                                        │
                                        ▼
                           recalculate tank A's 10:00 bucket
```

To recalculate that bucket, Acquirium gathers every reading from tank A's
streams (A1 and A2) in `[10:00:00, 10:01:00)`—three stored readings plus the
new one—and leaves out tank B and A1's 10:01:10 reading:

```text
already stored                         newly arrived
A1  10:00:10  20                        A2  10:00:40  26
A1  10:00:40  22                              │
A2  10:00:10  24                              │
       └──────────────────┬───────────────────┘
                          ▼
                  one four-row frame
                          │
                          ▼
          calculate({"temperature": frame}, context)
```

The `temperature` frame has six columns (`time`, `value`, `text`, `stream`,
plus `tank` and `temperature` from the query aliases; `text` and `temperature`
are omitted below). Sort by `time` if order matters; a single-stream `inputs`
frame omits query alias columns and carries only `time`, `value`, `text`, and
`stream`.

| time | value | stream | tank |
| --- | ---: | --- | --- |
| 2026-01-01 10:00:10 UTC | 20.0 | A1 | A |
| 2026-01-01 10:00:40 UTC | 22.0 | A1 | A |
| 2026-01-01 10:00:10 UTC | 24.0 | A2 | A |
| 2026-01-01 10:00:40 UTC | 26.0 | A2 | A |

`context` describes the scope, window, and merged instance parameters:

```python
{
    "output_time": datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc),
    "window_start": datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc),
    "window_end": datetime(2026, 1, 1, 10, 1, tzinfo=timezone.utc),
    "scope": "urn:input-demo:tank-a",
    "parameters": {},
}
```

### Output replacement

From `[20, 22, 24, 26]`, `calculate` returns `mean = 23` and `peak = 26`, which
Acquirium writes at `context["output_time"]` (`10:00:00`), replacing the old
results at that timestamp:

| Instance | Output timestamp | Before: mean / peak | After: mean / peak |
| --- | --- | ---: | --- |
| Tank A | 10:00:00 | 22 / 24 | **23 / 26** |
| Tank A | 10:01:00 | 28 / 28 | 28 / 28 (unchanged) |
| Tank B | 10:00:00 | 33 / 36 | 33 / 36 (unchanged) |

If a downstream transform reads Tank A's mean or peak, Acquirium recalculates
only its affected windows next. Correcting an existing reading follows the exact
same path.

## Timestamp fields

Sample timestamps record when an input observation occurred; output timestamps
record when a derived result applies. Input frames use Polars `Datetime("ns",
"UTC")` in `FixedBucket` windows and `Datetime("us", "UTC")` in `Pointwise` and
`Rolling` windows; `context` timestamps are timezone-aware Python datetimes
with microsecond precision.

| Field | Meaning |
| --- | --- |
| Input dataframe `time` | Sample timestamp of each input reading |
| `context["output_time"]` | Timestamp assigned to scalar outputs |
| `context["window_start"]`, `window_end` | Half-open `[start, end)` bounds of the window |
| Query dataframe `time` | Stored timestamp (sample time for raw data, output time for derived data) |

## Window types

The window determines which readings enter `calculate` and which output
timestamp receives the result. With tank A's four readings and a one-minute step:

| Window | Readings in a call | Mean output |
| --- | --- | --- |
| `aq.Pointwise()` | Readings at one exact timestamp (`[20, 24]` at 10:00:10; `[22, 26]` at 10:00:40) | `22` at 10:00:10; `24` at 10:00:40 |
| `aq.FixedBucket("1m")` | All four readings in `[10:00:00, 10:01:00)` | `23` at 10:00:00 |
| `aq.Rolling(lookback="1m", step="1m")` | Readings in `[10:00:00, 10:01:00]` (both endpoints included) | `23` at 10:01:00 |

```text
same tank A readings:       10:00:10 ●             10:00:40 ●

Pointwise:                          [call]                  [call]
Fixed bucket:          [──────────── one call ────────────────────)
                       10:00                                 10:01
                       ▲ result
Rolling at 10:01:       [──────────── one call ────────────────────]
                                                             ▲ result
```

Pointwise windows do not align or forward-fill readings across different
timestamps. A rolling window with a wider lookback (such as `2m`) can be
revisited by one reading across multiple grid points; adding `lookahead="1m"`
also includes samples after `output_time` (useful for interpolation).

## Scopes and outputs

The scope (`for_each`) controls which streams meet in one instance; `outputs`
controls how many streams each instance produces. Below, "one" and "many" count
**streams** for the 10:00 bucket after A2's reading arrives:

| Pattern | `for_each` / input | `outputs` | Streams produced |
| --- | --- | --- | --- |
| One-to-one | `for_each=temperatures`, `inputs=("temperature",)` | `{"mean": aq.Output()}` | 4 `mean` streams (A1=21, A2=25, B1=31, B2=35) |
| One-to-many | `for_each=temperatures`, `inputs=("temperature",)` | `{"mean": ..., "peak": ...}` | 8 streams: 2 per probe, computed in 1 call per probe |
| Many-to-one | no `for_each`, `collection_inputs=("temperature",)` | `{"mean": aq.Output()}` | 1 `mean` stream across all 8 readings (=28) |
| Many-to-many | `for_each=tanks`, `collection_inputs=("temperature",)` | `{"mean": ..., "peak": ...}` | 4 streams: `mean` and `peak` per tank |

Notice that `TankSummary` does not need `group_by("tank")` inside `calculate`:
`for_each=tanks` already separates Tank A and Tank B into independent instances.
If a transform needs the prior window's output (such as a running total), add
`previous` as a fourth parameter to `calculate`; see
[Sequential calculations](../reference/transforms/transform-class.md#sequential-calculations).

For runnable calculations, continue with
[Write a soft sensor](../how-to/write-soft-sensors.md). For full input frame and
window details, see the [transform reference](../reference/transforms/transform-class.md#calculations).
[Derived stream updates](transforms.md) explains how Acquirium handles code
changes, canonical stages, and failures.

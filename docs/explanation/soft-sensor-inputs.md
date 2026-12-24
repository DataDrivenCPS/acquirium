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

First we define this calculation. Then we insert a reading and trace its
effect on the results.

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

These queries find the tanks, and each tank's raw temperature measurements:

```python
tanks = aq.Query().entity("https://watermetadata.org/ontology/watr#Tank", alias="tank")
temperatures = tanks.measurement(alias="temperature", label="Raw temperature")
```

`temperatures` matches these stream/tank pairs, with URIs shortened for
display:

| stream | tank |
| --- | --- |
| A1 | A |
| A2 | A |
| B1 | B |
| B2 | B |

A scope is what one instance of a transform calculates for. A time window selects
readings by their sample timestamps.

With `for_each=tanks`, each tank is a scope, and gets its own instance. Each
row of `temperatures` belongs to the tank it was matched through, so tank A's
instance reads A1 and A2, and tank B's reads B1 and B2.

### Transform class

The class declares the input labels, the output ports and the window, and
`calculate` does the work. `inputs` maps each label to a Polars dataframe of
the readings for one instance and time window. `context` is a dictionary
describing that instance and window, including the timestamp for the result.
A value returned for a port becomes a reading at that timestamp.

Each tank has two probes, so `temperature` is a collection input: it reads
every stream that matches for the scope. A label in `inputs` would read
exactly one stream, and two matches would make installing fail.

`calculate` computes the mean and peak of the frame's `value` column. Save it
as `temperature_apps.py`:

```python
import acquirium as aq


class TankSummary(aq.Transform):
    collection_inputs = ("temperature",)
    # Declare the two outputs that calculate() returns.
    outputs = {"mean": aq.Output(), "peak": aq.Output()}
    window = aq.FixedBucket("1m")  # One non-overlapping minute per result.

    def calculate(self, inputs, context):
        # Ignore missing values.
        values = inputs["temperature"]["value"].drop_nulls()
        return {"mean": values.mean(), "peak": values.max()}


tanks = aq.Query().entity("https://watermetadata.org/ontology/watr#Tank", alias="tank")
temperatures = tanks.measurement(alias="temperature", label="Raw temperature")
by_tank = TankSummary(name="tank-temperature-summary", for_each=tanks, inputs={"temperature": temperatures})
```

### Transform instance

`by_tank` is the instance, and the server's configuration installs it:

```toml
[[transforms]]
spec = "temperature_apps.py:by_tank"
```

Run `uv run --locked python run.py` in `examples/soft_sensors` to watch
the two means change when a probe moves to another tank.
See [registering streams](../reference/client/streams.md#acquiriumregister_streams)
to connect probes to properties in the tank model.

The class declares its outputs in `outputs`. Here it declares `mean` and
`peak`; these names are its output ports. `calculate` returns values under
those names. Acquirium creates a `mean` stream and a `peak` stream for each
tank.

`for_each=tanks` gives tank A one instance, with A1 and A2, and tank B
another, with B1 and B2.

`FixedBucket("1m")` divides each instance's data into non-overlapping minutes:

```text
                         10:00                  10:01                  10:02
tank A (A1 and A2)        [ one bucket            )[ next bucket         )
tank B (B1 and B2)        [ a separate bucket     )[ next bucket         )
```

Each bucket includes its start and excludes its end. A reading exactly at
10:01 belongs to the second bucket. Acquirium stamps each result at its
bucket's start.

On installation, Acquirium calculates the results for stored readings. After
each write, it recalculates the affected buckets.

## Reading insertion and recalculation

Suppose these readings have already been stored and processed. All times here
are January 1, 2026, in UTC. A dash means no reading is stored at that time.

| Probe | Tank | At 10:00:10 | At 10:00:40 | At 10:01:10 |
| --- | --- | ---: | ---: | ---: |
| A1 | A | 20 | 22 | 28 |
| A2 | A | 24 | — | — |
| B1 | B | 30 | 32 | — |
| B2 | B | 34 | 36 | — |

Tank A's 10:00 bucket currently contains `[20, 22, 24]`, so its mean is 22
and its peak is 24. The A1 reading at 10:01:10 is in a different bucket.

At 10:05, a delayed reading arrives from A2: **26 °C, sampled at 10:00:40**.
The probes are registered under source `"input-demo"` with local names
`"a1"`, `"a2"`, `"b1"`, and `"b2"`. Insert the reading:

```python
# Supply the time of the sample, even though it reaches the server later.
client.insert_timeseries("input-demo", "a2", [("2026-01-01T10:00:40Z", 26.0)])
```

The `Z` sets the time zone to UTC. A timestamp of
`"2026-01-01T03:00:40-07:00"` represents the same instant.

### Instance and window selection

```text
incoming: A2, 10:00:40, 26 °C
    │
    ├─ stream A2 belongs to tank A's instance
    │
    └─ sample time 10:00:40 falls in [10:00:00, 10:01:00)
                                        │
                                        ▼
                           recalculate tank A's 10:00 bucket
```

The sample timestamp, 10:00:40, selects the 10:00 bucket.

### Input dataframe

To recalculate tank A's 10:00 result, Acquirium selects readings that satisfy
both conditions:

- Their stream belongs to tank A: A1 or A2.
- Their sample timestamp is at or after 10:00:00 and before 10:01:00.

Three stored readings and the new reading match. The mean and peak describe
the whole bucket, so Acquirium passes all four readings to `calculate`:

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

not included: tank B's readings, or A1's reading at 10:01:10
```

The `temperature` frame has six columns. Four are shown below. `time`
contains each reading's sample timestamp as a UTC datetime with microsecond
precision. URIs are abbreviated. Sort by time if the calculation requires
ordered readings.

| time | value | stream | tank |
| --- | ---: | --- | --- |
| 2026-01-01 10:00:10 UTC | 20.0 | A1 | A |
| 2026-01-01 10:00:40 UTC | 22.0 | A1 | A |
| 2026-01-01 10:00:10 UTC | 24.0 | A2 | A |
| 2026-01-01 10:00:40 UTC | 26.0 | A2 | A |

The last row is the new reading; the other three were already stored.

`stream` identifies the probe's stream. A collection input's frame also has a
column for each alias in its query: `tank` holds the tank the row was matched
through, and `temperature`, not shown, holds the probe's point. The remaining
column is `text`, which is null here. A frame for a label in `inputs` has only
`time`, `value`, `text` and `stream`, since it reads one stream.

### Calculation context

Acquirium passes `context` as `calculate`'s second argument. It tells the
calculation which window it is processing and provides the instance's
parameters. The calculation can use these details to decide how to process
the readings.

This call is for **tank A**, whose URI is `urn:input-demo:tank-a`. Its
window is 10:00:00 through 10:01:00. The timestamp values in `context` are
timezone-aware Python datetimes:

```python
{
    "output_time": datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc),
    "window_start": datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc),
    "window_end": datetime(2026, 1, 1, 10, 1, tzinfo=timezone.utc),
    "scope": "urn:input-demo:tank-a",  # The instance's scope: tank A.
    "parameters": {},
}
```

The instance's `parameters`, merged with any `scope_parameters` for tank A,
appear in `parameters`.

The one-minute bucket includes 10:00:00 and excludes 10:01:00. A sample exactly
at 10:01:00 belongs to the next bucket.

### Output replacement

Acquirium calls `calculate`. It calculates a mean of 23 and a peak of 26 from `[20, 22, 24, 26]`.

Acquirium creates one reading per returned value at
`context["output_time"]`, which is 10:00:00 for this bucket.

```text
inputs for tank A                  results for tank A

10:00:10   20, 24  ─┐              mean stream: 10:00:00 → 23
                   ├─ calculate ─►
10:00:40   22, 26  ─┘              peak stream: 10:00:00 → 26
```

Acquirium replaces the old results at the **same output timestamp**:

| Instance | Output timestamp | Before the write: mean / peak | After the write: mean / peak |
| --- | --- | --- | --- |
| Tank A | 10:00:00 | 22 / 24 | **23 / 26** |
| Tank A | 10:01:00 | 28 / 28 | 28 / 28, unchanged |
| Tank B | 10:00:00 | 33 / 36 | 33 / 36, unchanged |

The incoming reading changed tank A's 10:00 bucket. Acquirium leaves tank B
and tank A's next bucket unchanged. If another transform reads the changed mean or
peak, Acquirium recalculates its affected results next.

A correction follows the same path. If we write a different value for A2 at
10:00:40, Acquirium replaces that sample. It rebuilds the four-row frame and
calls `calculate` with the corrected value.

## Timestamp fields

A sample timestamp is the time represented by an input reading. An output
timestamp is the time represented by a result. Input frame timestamps use
Polars `Datetime("us", "UTC")`. Context timestamps are timezone-aware
Python datetimes. Both have microsecond precision.

| Field | Meaning |
| --- | --- |
| Input dataframe `time` | Sample timestamp supplied when the reading was inserted. |
| `context["output_time"]` | Timestamp assigned to scalar outputs. |
| `context["window_start"]` | Start of the time window used to select input readings. |
| `context["window_end"]` | Exclusive end of that time window. |
| Query dataframe `time` | Stored timestamp of each reading: the sample timestamp for raw data or the output timestamp for derived data. |

Arrival time is when Acquirium receives a reading. Execution time is when it
runs `calculate`. Acquirium selects windows using the sample timestamp.

## Window types

The window type determines which readings enter a call and the timestamp of
its results. For a rolling window, `lookback` sets how far back to read
from the output timestamp. `step` sets the interval between output
timestamps. These examples use tank A's four readings and a one-minute step.

| Window | Readings in a call | Mean output |
| --- | --- | --- |
| `aq.Pointwise()` | At 10:00:10: 20 and 24. At 10:00:40: 22 and 26. | 22 at 10:00:10; 24 at 10:00:40. |
| `aq.FixedBucket("1m")` | All four readings in the 10:00 minute. | 23 at 10:00:00, the bucket start. |
| `aq.Rolling(lookback="1m", step="1m")` | For the output at 10:01: all four readings from 10:00 through 10:01. | 23 at 10:01:00. |

```text
same tank A readings:       10:00:10 ●             10:00:40 ●

Pointwise:                          [call]                  [call]
Fixed bucket:          [──────────── one call ────────────────────)
                       10:00                                 10:01
                       ▲ result
Rolling at 10:01:       [──────────── one call ────────────────────]
                                                             ▲ result
```

A pointwise call can contain several rows if several probes have readings at
that exact timestamp. Readings at different timestamps are not automatically
aligned or filled forward.

A reading can affect several rolling windows. With a two-minute lookback and
a one-minute step, Acquirium recalculates both of these when the A2 reading at
10:00:40 arrives:

```text
output at 10:01:00: pull tank A's readings from 09:59:00 through 10:01:00
output at 10:02:00: pull tank A's readings from 10:00:00 through 10:02:00
                                                ▲
                       both ranges include the sample at 10:00:40
```

Acquirium builds an input frame for each window. The second frame also
includes A1's reading at 10:01:10, because it falls within that window.

A rolling window includes both endpoints. Adding `lookahead="1m"` lets
the call also read samples up to one minute **after** its output timestamp.
This is useful for interpolation; a later sample can fill an earlier gap.
As later data arrives, that earlier output may change.

The step sets the interval between output timestamps. Acquirium calculates
from available readings and updates results when the inputs change. It can
publish a bucket's result before the bucket ends.

## Scopes and outputs

The following classes and instances change the data flow's scopes or output
ports. The numbers show the 10:00 bucket after the A2 reading has arrived.
Here, “one” and “many” count **streams**, not dataframe rows or calls.

| Pattern | Scope | Output ports | Result for these four probes |
| --- | --- | --- | --- |
| One-to-one | Each probe's stream | `mean` | Four mean streams. |
| One-to-many | Each probe's stream | `mean`, `peak` | Eight streams: two per probe. |
| Many-to-one | None: one instance | `mean` | One mean stream. |
| Many-to-many, by tank | Each tank | `mean`, `peak` | Four streams: two per tank. |

### One-to-one: mean per probe

```text
A1 ─► its instance ─► A1 mean = 21
A2 ─► its instance ─► A2 mean = 25
B1 ─► its instance ─► B1 mean = 31
B2 ─► its instance ─► B2 mean = 35
```

```python
class ProbeMean(aq.Transform):
    inputs = ("temperature",)
    outputs = {"mean": aq.Output()}
    window = aq.FixedBucket("1m")

    def calculate(self, inputs, context):
        return {"mean": inputs["temperature"]["value"].mean()}


per_probe = ProbeMean(name="probe-means", for_each=temperatures, inputs={"temperature": temperatures})
```

A `for_each` query that ends at the measurement makes each probe's point a
scope. Each instance reads exactly one stream, so `temperature` is an
ordinary input. A1's frame has just its two rows, `[20, 22]`. The other
probes' readings go to their own instances.

### One-to-many: mean and peak per probe

```text
A1 ─► calculate([20, 22]) ─┬─► A1 mean = 21
                           └─► A1 peak = 22

Repeat independently for A2, B1, and B2.
```

```python
class ProbeSummary(aq.Transform):
    inputs = ("temperature",)
    outputs = {"mean": aq.Output(), "peak": aq.Output()}
    window = aq.FixedBucket("1m")

    def calculate(self, inputs, context):
        values = inputs["temperature"]["value"].drop_nulls()
        return {"mean": values.mean(), "peak": values.max()}


per_probe_summary = ProbeSummary(
    name="probe-summaries", for_each=temperatures, inputs={"temperature": temperatures},
)
```

The input frame is unchanged from one-to-one. A1 still gets one call with
two rows. That call now returns two named results, creating two streams per
probe. Additional ports do not cause additional Python calls.

### Many-to-one: overall mean

```text
A1 ─┐
A2 ─┤
    ├─► one frame with eight readings ─► overall mean = 28
B1 ─┤
B2 ─┘
```

```python
class OverallMean(aq.Transform):
    collection_inputs = ("temperature",)
    outputs = {"mean": aq.Output()}
    window = aq.FixedBucket("1m")

    def calculate(self, inputs, context):
        return {"mean": inputs["temperature"]["value"].mean()}


overall = OverallMean(name="overall-temperature", inputs={"temperature": temperatures})
```

Without `for_each`, the transform has one instance, and its collection input reads
every matched stream. Its frame contains all eight readings, so the overall
mean is 28. Every observation has equal weight; a probe reporting more often
would contribute more rows.

### Many-to-many: mean and peak per tank

This is our original `by_tank` instance:

```text
A1 ─┐                              ┌─► A mean = 23
    ├─► tank A: four rows ─► call ──┤
A2 ─┘                              └─► A peak = 26

B1 ─┐                              ┌─► B mean = 33
    ├─► tank B: four rows ─► call ──┤
B2 ─┘                              └─► B peak = 36
```

Four input streams become two instances, each with two outputs. More
generally, each scope gets one stream per output port. The scope controls
which streams meet; the ports control what each instance publishes. A stream
that matches through two scopes contributes to both instances' calculations.

Declaring just `mean` would instead produce two streams, one per tank.
`calculate` does not need a Polars `group_by("tank")`: Acquirium has already
separated the instances by tank.

## Sequential calculations

Everything above calls `calculate` once per instance and window, in any
order. A `calculate` with a fourth parameter, `previous`, runs one window at a
time in timestamp order, and `previous` holds the instance's results from the
window before. That suits a running total or filter that uses its previous
result. It does not change which streams an instance reads, and earlier
output timestamps remain distinct from the current one.

For runnable calculations, continue with
[Write a soft sensor](../how-to/write-soft-sensors.md). For every frame
column and option, see the [transform reference](../reference/transforms/transform-class.md#calculations).
[Derived stream updates](transforms.md) explains what happens when an old
reading, the plant model, or a calculation changes.

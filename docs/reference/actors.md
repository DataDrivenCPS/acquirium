---
title: Actors
---

An actor is a class whose callbacks Acquirium runs on timers, and when the
streams matched by one of its query inputs change. Each callback returns a
`Transition`: the state to save and the readings to publish. For a guided
introduction, see [Soft sensor actors](../explanation/soft-sensor-actors.md).

| Item | Kind | What it is |
|---|---|---|
| [`aq.Actor`](#aqactor) | class | the base class: inputs, outputs, timers, state codec |
| [`[[actors]]`](#actors-configuration) | config | installs an instance at startup and on reload |
| [Callbacks](#callbacks) | methods | `initial_state`, `on_timer`, `on_graph_change` |
| [State](#state) | checkpoint | JSON, or a codec's bytes beside the data directory |
| [`aq.TimerFired`](#aqtimerfired) | message | passed to `on_timer` |
| [`aq.GraphChange`](#aqgraphchange) | message | passed to `on_graph_change` |
| [`InputSnapshot`](#inputsnapshot) | class | reads the actor's inputs for one call |
| [`aq.Transition`](#aqtransition) | class | what a callback returns |

## `aq.Actor`

A subclass sets class attributes and defines the callbacks. An instance binds
the class's input labels and names the actor.

```python
class TurbidityAlarm(aq.Actor):
    inputs = ("turbidity",)
    outputs = {"alarm": aq.Output()}
    timers = {"check": "15m"}

    def initial_state(self):
        return {"alarms": 0}

    def on_timer(self, tick):
        latest = tick.snapshot.read("turbidity").tail(1)
        high = not latest.is_empty() and latest["value"][0] > 1.0
        return aq.Transition(
            {"alarms": self.state["alarms"] + high},
            {"alarm": [(tick.scheduled_at, 1 if high else 0)]},
        )


alarm = TurbidityAlarm(
    name="turbidity-alarm",
    inputs={"turbidity": aq.Stream.from_source("filter", "turbidity")},
)
```

**Class attributes**

- `inputs` (`tuple[str, ...]`): the labels the callbacks read from a
  snapshot.
- `outputs` (`dict[str, aq.Output]`): the streams the actor publishes. A
  text output sets `value_kind="text"`; `unit` and `quantity_kind` are
  registered with the stream.
- `timers` (`dict[str, str | timedelta]`): at least one timer, each a
  positive duration such as `"15m"`, in whole microseconds.
- `state_codec` (optional): an object codec class, such as
  `aq.PickleCodec` or `aq.CloudpickleCodec`, that encodes the whole state.
  Without one the state must be JSON. See [State](#state).

**Instance arguments**

- `name` (`str`): letters, digits, `_`, `.` and `-` only. Outputs are
  published under the source `actor:<name>`, and the name must be unique
  on the server.
- `inputs` (`dict[str, Stream | Query]`): binds every declared label. A
  `Stream` always reads one stream. A `Query` is resolved against the graph
  before each call and must select at least one measurement. Both read each
  measurement's canonical stage, as app inputs do: a query measurement that
  names an app reads that app's stage, and `.view("raw")` the original
  readings. Text in an `aq.Query()`, such as
  `entity("tank")`, is resolved when the server installs the actor.

The worker builds the class once per start. The class must be defined at the
top level of a `.py` file: its file and imports are captured like an app's,
so editing them restarts the actor on the next reload.

**Raises**

`ValueError` or `TypeError` when any of the rules above is broken.

## Actors configuration

```toml
[[actors]]
spec = "turbidity_alarm.py:alarm"
```

`spec` is `file_or_module:name`. Relative file paths resolve against the
directory of `acquirium.toml`. `name` is a module-level `aq.Actor` instance.

At startup the server registers each actor's output streams, then starts the
actor. `acquirium reload` installs exactly the configured actors together with
the configured apps, all or nothing:

- A new entry starts.
- An entry no longer listed stops, and its saved state is deleted.
- A changed entry (another file, binding, output, timer, or codec) stops and
  restarts from its committed state.
- An unchanged entry keeps running.

If any entry fails to load, nothing changes and the reload reports the error.

## Callbacks

Acquirium calls each actor from a single thread, one message at a time.
Before each call it sets `self.state` to the last saved state, so a failed
call never leaks its changes into the next one.

| Method | Called | Returns |
|---|---|---|
| `initial_state()` | once, when the actor has no saved state | the first state, any JSON value |
| `on_timer(tick: TimerFired)` | for each due tick | `Transition` |
| `on_graph_change(change: GraphChange)` | when a query input's matches change | `Transition` |

**Timers.** Ticks fall on multiples of the interval counted from the Unix
epoch. An hourly timer fires on the hour, and a daily timer fires at
midnight UTC. The first tick is the first one after the actor starts. If
the actor falls behind, it runs only the latest due tick for each timer.
Ticks missed while the server was down are not replayed.

**Graph changes.** `on_graph_change` is called only when the actor has at
least one `Query` input. It is called when the streams a query matches, or
the metadata it selects, differ from what the actor last saw. Resolving
the inputs at startup does not call it. When a graph change and a tick are
both due, `on_graph_change` runs first, and the tick uses the new matches.

**Errors.** When a callback raises, or its transition is rejected (for
example, a non-finite number for a numeric output), the error is logged.
The saved state and published outputs stay as they were. A tick whose
callback failed is not retried, and the actor goes on to the next message.

## State

The actor's state is published with its readings, in one request, as a
checkpoint on the stream `urn:acquirium:actor-state:<name>`. A restart
resumes from the latest published checkpoint, so it never sees a state
without the readings that came with it.

Without `state_codec`, the checkpoint holds the state as JSON: dicts, lists,
strings, numbers, booleans and `None`, with no NaN.

With `state_codec`, the state can be any object the codec encodes, such as a
fitted model. The encoded bytes are written durably to
`<data_dir>/actor-state/<name>/` before the checkpoint is published, and the
checkpoint holds their digest, size and codec, and the Python version and
distribution versions that wrote them. Only the latest published checkpoint's
bytes are kept. The state is decoded once at start and reused while callbacks
succeed; after a failure it is decoded again from the committed bytes.

- An encoded state larger than `actor_state_max_bytes` (64 MiB by default;
  `[server] actor_state_max_bytes` or `ACQUIRIUM_ACTOR_STATE_MAX_BYTES`)
  fails that callback, and nothing is published.
- A checkpoint written with another codec, or by another Python or
  distribution version, stops the actor with an error instead of decoding
  it. To start over, remove the entry and reload, which deletes the saved
  state; adding it back starts from `initial_state()`.

## `aq.TimerFired`

| Attribute | Type | Meaning |
|---|---|---|
| `name` | `str` | the timer's key in the class's `timers` |
| `scheduled_at` | `datetime` | the UTC time the tick was due, not the time it ran |
| `interval` | `timedelta` | the timer's interval |
| `snapshot` | `InputSnapshot` | the inputs, as published when the call started |

## `aq.GraphChange`

| Attribute | Type | Meaning |
|---|---|---|
| `old_revision`, `new_revision` | `int` | graph revisions before and after the change |
| `inputs` | `Mapping[str, InputChange]` | only the query inputs that changed |
| `snapshot` | `InputSnapshot` | the inputs at `new_revision` |

Each `InputChange` has `added_streams` and `removed_streams` (tuples of
stream URIs), and `old_metadata` and `new_metadata` (Polars DataFrames, in
the same form as `InputSnapshot.metadata()`).

## `InputSnapshot`

One snapshot holds one published epoch of readings and one assignment of
query inputs to streams. Every read from it during a call sees the same
data, even when new readings arrive or the graph changes during the call.

Time ranges include `start` and exclude `end`. Either can be omitted. Both
accept a `datetime` (a `pd.Timestamp` is one), UTC nanoseconds as an `int`,
or an ISO 8601 string. A `datetime` without a time zone is read as UTC.

### `InputSnapshot.read`

```python
snapshot.read(name, *, start=None, end=None)
```

**Returns**

A Polars DataFrame with columns `time` (UTC datetime), `value` (`Float64`,
null for text readings) and `text`. A `Query` input also has a
`stream_uri` column. A stream with no readings yet gives no rows.

**Raises**

`KeyError` when `name` is not a declared input.

### `InputSnapshot.metadata`

```python
snapshot.metadata(name)
```

**Returns**

For a `Query` input, the metadata the query selected, one row per match.
For a `Stream` input, one `stream_uri` column with one row.

### `InputSnapshot.query`

```python
snapshot.query(*names).dataframe(*, start=None, end=None)
```

Reads several inputs into one frame. With no names it reads every declared
input.

**Returns**

A Polars DataFrame with columns `input`, `stream_uri`, `time`, `value` and
`text`.

**Raises**

`KeyError` when a name is not a declared input.

### Other attributes

| Attribute | Type | Meaning |
|---|---|---|
| `epoch` | `int` | the published data epoch being read |
| `graph_revision` | `int \| None` | the graph revision of the query assignments; `None` when every input is a `Stream` |

## `aq.Transition`

```python
aq.Transition(state, writes={})
```

**Parameters**

- `state`: the state to save: JSON, or any object the class's
  `state_codec` encodes. Return `self.state` to keep the current state.
- `writes` (`dict[str, list[tuple[timestamp, value]]]`): readings to
  publish, keyed by output name. A timestamp is a `datetime`, an `int` of
  UTC nanoseconds or an ISO string. A numeric output takes a Python `int`
  or `float`. NumPy scalars are rejected, so convert them with `float()`.
  A text output takes a `str`.

The state and the writes are published together, so a restart never sees
one without the other.

**Example**

```python
return aq.Transition({"fits": self.state["fits"] + 1},
                     {"permeability": [(tick.scheduled_at, 2.0)]})
```

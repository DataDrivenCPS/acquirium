---
title: Actors and timers
---

Use a **transform** when a late reading should repair a historical result.
Use an **actor** when work should happen on a schedule and remember the
outcome of the last successful callback. A timer observes the data available
when it runs. Correcting an old reading does not replay earlier timer ticks.

## Run a counter every five seconds

Save this in `heartbeat.py` alongside the server configuration.

```python
import acquirium as aq

class Heartbeat(aq.Actor):
    timers = {"pulse": "5s"}
    outputs = {"count": aq.Output()}

    def initial_state(self):
        return 0

    def on_timer(self, tick):
        count = self.state + 1
        return aq.Transition(state=count, writes={"count": [(tick.scheduled_at, count)]})

heartbeat = Heartbeat(name="heartbeat")
```

Add this entry to the server's `acquirium.toml`. Retain the entries for all
other actors and transforms you want to keep.

```toml
[[actors]]
spec = "heartbeat.py:heartbeat"
```

Start the server with that configuration, or review `acquirium reload --dry-run`
and run `acquirium reload` on an existing server. After a tick, read
`acq.stream("actor:heartbeat", "count").dataframe()` with a connected client.
The count advances once per successful callback. If several ticks of the
same timer were missed, the actor runs the newest due tick.

Moving an actor to another file or changing the target in its `spec`
requires approval. See [Deploying transforms](transform-deployment.md)
for preview, replacement and retry instructions.

## Declaration and callbacks

| Interface | Contract |
|---|---|
| `MyActor(name=..., inputs=...)` | Define the subclass at module level. Bind each declared input label to a stream or measurement query. Omit the mapping for an actor without inputs. |
| `inputs` | Tuple of labels. For example, declare `inputs = ("flow",)` and supply `inputs={"flow": aq.Stream.from_source("lab", "flow")}`. |
| `timers` | Map one or more names to positive duration strings or timedeltas with microsecond precision. |
| `outputs` | Map port names to `aq.Output` declarations. The output source is `actor:<name>`. |
| `initial_state()` | Supply the state before the first checkpoint. Use JSON-compatible values by default or specify a `state_codec` class. |
| `on_timer(tick)` | Receives `aq.TimerFired` with `name`, `scheduled_at`, `interval` and `snapshot`. |
| `on_graph_change(change)` | Optional. Receives `aq.GraphChange` with old and new revisions, a snapshot and an `inputs` mapping of changed query bindings. Each `aq.InputChange` reports added and removed streams and old and new metadata. |
| `aq.Transition(state, writes={})` | Return the next state and optional mapping of output ports to sequences of timestamp/value pairs. |

## Read a consistent set of inputs

Within a callback, `tick.snapshot.epoch` identifies the published view.
Use a bounded read when the archive is large. For example, inside a
callback with a bound `flow` input:

```python
from datetime import timedelta

end = tick.scheduled_at
rows = tick.snapshot.read("flow", start=end - timedelta(minutes=10), end=end)
```

The read includes the start and excludes the end. A query input retains
`stream_uri` to distinguish members. Use `snapshot.metadata("flow")` to
inspect its matches. Read several inputs at the same snapshot with
`tick.snapshot.read(["flow", "pressure"], start=start, end=end)`.
Each row retains its input label and stream URI. Inputs in the same view
share one request, even when two labels refer to the same stream.
Use `tick.snapshot.query("flow", "pressure")` to defer the read until
you call `.dataframe()`.

## Restart and removal

The server publishes the checkpoint, timer progress and output rows
together. If a callback raises, the next callback starts from the previous
committed state. External effects such as sending a message fall outside
that transaction.

Restarting with the same declaration restores the checkpoint. Removing
the actor from the configuration and reloading deletes its checkpoint.
Changing the declaration restarts the child from its saved state. A callback
that outlives epoch retention can fail when it reads. It cannot silently
switch to a newer epoch.

## Child processes and recovery

Each actor runs in its own Python process. Use a unique name containing
letters, digits, underscores, dots or hyphens. Names must be safe directory
components and distinct ignoring case. The server refuses redirected state
directories before cleanup. Keep the whole `actor-state/` directory with
the engine when backing up a closed store.

JSON checkpoints are ordinary engine text readings subject to request
limits. With a `state_codec`, the actor first stores encoded bytes under
`actor-state/<name>/`. The checkpoint records the digest, size, codec and
dependency versions. A missing or corrupt file or incompatible runtime
prevents startup. Restore the matching backup and environment before retrying.
Newly encoded checkpoint files are limited to 64 MiB.
Only use codecs such as PickleCodec with trusted state.

Reload registers output streams before installing the transform plan.
Registrations can remain after an installation error. Dry runs evaluate
bindings against the existing graph. A new actor output can change those
bindings during installation. If publication is pending, the response
contains a receipt. Retry reload after publication. Configurations with
actors can start callbacks while historical builds continue.

Check `acquirium actor list` and `acquirium actor logs heartbeat -f`.
A failed start leaves the installed plan, other children and saved state
intact. The reload command exits with code 1. Fix the cause and rerun
`acquirium reload`. Unchanged healthy processes keep their PIDs. The Python
result includes `actors.failed` by name. At startup, `GET /startup` reports
the initial deployment result and error. `installed` means the attempt finished.
Development mode with `--reload` disables managed child processes.

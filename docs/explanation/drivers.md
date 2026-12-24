---
title: Drivers
---

Plant data comes from heterogeneous sources: a SCADA historian, a lab
spreadsheet dropped into a folder every morning, an MQTT broker, a process
simulation, a single instrument on a serial line.
They differ in three ways that matter to us.

- **Pull or push.** Some sources have to be polled (a historian, a file
  directory, a simulation), others push readings to you when they feel like it
  (a broker, a callback-based SDK).
- **Shape.** Some deliver one reading at a time, others a whole frame per
  visit; some name streams by column, others by topic or tag.
- **Continuity.** Ingestion is not a one-off import.
  A plant produces data as long as it runs, so the process reading it has to
  keep running too, survive restarts, and pick up where it left off.

We could ask every source to be adapted to a common format and then imported.
Instead, we accept the differences and put a small piece of code, a driver,
between each source and the server.
A driver knows one source: how to reach it, which streams it produces, and
how to turn what it reads into `(stream, timestamp, value)` observations.
Everything that is the same for every source, scheduling, registration,
batching, insertion, state and shutdown, is owned by the platform, so a
driver stays small and the platform can run many of them side by side.

This split is also what ties data to meaning.
A driver declares its streams against points in the semantic model, so the
moment a reading arrives it is already attached to the equipment, the unit
and the quantity it describes, and every query in this documentation can find
it.

## Drivers and the engine

Event drivers buffer samples until the [first flush limit](../reference/drivers/configuration.md#event-buffering).
The sender waits for admission while callbacks continue to collect samples.
Each sample keeps its original timestamp. Until admission a crash can lose
buffered readings, so use a replayable source when loss is unacceptable.

The [Escapement inbox](escapement-core.md#writes) holds accepted writes.
A source publication makes the readings visible. Derived calculations
can finish later, including during long rebuilds.

The loops meet at three points:

- **Acceptance hands over responsibility.** Until a write is accepted, the
  reading is held by its source or by the driver. Afterwards the server holds
  it, through crashes and restarts. A source that can redeliver, such as an
  MQTT broker, is therefore acknowledged at acceptance, never on receipt.
- **A full inbox pushes back.** The inbox holds `max_pending_requests`
  accepted writes (100,000 by default). If publication falls that far behind,
  inserts get 503, and drivers keep their rows and retry.
- **They share a store.** Admission and publication commit to the same database,
  so heavy publication can also lengthen the acceptance round trip.

Between the source and publication, a reading is in one of these places:

| Stage | Held by | Survives |
|---|---|---|
| Not yet accepted, from a broker | the broker, until acknowledged | a driver crash; a broker restart only if the broker persists its queues |
| Not yet accepted, from a polled source | the driver's memory | nothing, though it is held only from the read until its insert is accepted |
| Accepted, not yet published | the inbox | a server crash or restart; it is processed at the next start |
| Published | the store | a server crash or restart; recovery from storage loss requires a backup |

Drivers run as children of the server, so a server restart stops them too.
Accepted writes wait in the inbox, but while the drivers are down a broker
has to queue what arrives, and its own limits decide how much it keeps. See
[MQTT driver settings](../reference/drivers/built-in-drivers.md#mqttingestdriver).

## Deleted streams

When a user deletes a stream a driver reports ([Deleting a stream](stream-lifecycle.md#deleting-a-stream)), the server refuses that stream's writes.
Every driver that inherits `IngestDriver` (polling, event and file drivers) handles it the same way:

- A request with rows of a deleted stream is refused as a whole, naming the deleted streams.
  The driver suspends them, removes their rows and sends the rest under a new request ID derived from the old one.
- Callbacks registered with `when_accepted()`, broker acknowledgements and a file driver's cursor advance only once the rest is accepted.
  A request left with no rows counts as accepted, so the driver moves on.
- While a stream is suspended, `add()` drops its readings and counts them, and registration skips it.
- A stream still being deleted, a network error or any other failure keeps the rows, and the driver sends them again. Only a definitive deletion drops rows.
- Once rows are dropped from a request, every resend of it drops them too, under the same request ID, even if the stream was undeleted in between. A file page or a frame from `collect()` whose insert failed is sent again as it was, not read again. A part already accepted for one source is not sent again when another source's part failed.

The driver reads the server's deletions at setup, and again whenever the `stream_lifecycle` revision of `GET /graph_version` moves.
It checks that revision with the graph, every [`graph_poll_interval`](../reference/drivers/configuration.md#keys-read-for-every-driver) seconds: by default 10, or the tick interval of a driver that ticks less often.
After `acquirium stream undelete` it registers the stream again and reports it, without restarting.
The readings it skipped in between are not replayed.

A driver can miss a deletion entirely, when the stream is deleted and undeleted between two checks.
It then registers the stream again at its next check, or as soon as an insert fails, and readings it read in between go to the new stream: it never decided to drop them.
The same holds after a driver restart: decisions live with the pending request in memory, so a broker's redelivered messages and a page read again start over.

`acquirium driver list` shows such a driver as `degraded`, and `acquirium driver inspect NAME` lists the suspended streams.

Start with [File ingestion driver](../tutorials/advanced/writing-a-driver.md) to write one.
The [driver reference](../reference/drivers/_index.md) lists hooks and configuration.

A driver keeps completed source replies and excluded streams while retrying
a delivery. If a full request was accepted but its reply was lost, deleting
a stream can change the retry into a smaller request with a new ID. Surviving
readings may then overwrite corrections at the same timestamps. Pause delivery
and resolve uncertain writes before correcting those keys. File drivers
restart from the saved cursor and can also replay unacknowledged pages.

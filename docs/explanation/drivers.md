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
- **File drivers keep pace.** A long inbox makes publication slower, as
  clearing a published write rewrites the data of those still waiting. A file
  driver therefore stays about one large file ahead: it reads the next file
  while the last one publishes, and sends it once no more than 500,000 rows
  wait. If they still wait after 5 minutes, the tick fails and the file is
  sent on a later one.
- **Large imports seal once.** Escapement moves old readings into Parquet
  files as soon as it has caught up with them, and rewrites those files when
  more readings arrive for the same weeks. A file driver that sends 500,000
  rows or more in one tick therefore asks the server to hold that off. The
  readings are available meanwhile, but stay in `catalog.duckdb`, which grows
  with the import. They move to Parquet after the first tick that sends less,
  or 15 minutes after the driver was last heard from. Until then the server
  seals no other source's readings either.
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

A driver reports the channels it declares. To retire one, remove it from the
driver and restart it, or update the mapping used by a graph-driven producer.
Then [delete the stream](stream-lifecycle.md#deleting-a-stream).

If the channel stays enabled, the next delivery can recreate it.
During deletion the server refuses the whole batch. The driver keeps the
batch and retries. Once the server reports a missing registration, the driver
registers again and resends the same rows with the same request ID.
This protects corrections on other channels if the first reply was lost.
Buffered rows can still carry timestamps from before deletion.

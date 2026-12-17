---
title: Escapement core
---

Escapement is Acquirium's time-series store and execution engine. The
server owns one engine. Its store is the `escapement` directory under the data
directory: a DuckDB catalog, with older spans of readings sealed into Parquet
files. Set `engine_path` to use another directory.

The engine keeps a durable inbox of accepted writes and plan activations. An
epoch driver publishes each run of accepted requests as a source epoch, which
makes the writes readable. A background evaluator then brings the derived
streams up to the published sources in passes, each published as an epoch of
its own, so a write never waits for a calculation. Work too large for a pass,
such as the history of a new or redefined transform, is built in the
background beside the live passes. Readers see the last published epoch.

Acquirium owns everything semantic: the graph and its ontology inference,
stream registrations, transform compilation, unit resolution, and the HTTP and Python
interfaces. Stream registrations live in RDF. The server rebuilds its reference lookup
whenever the graph changes. Experiment records are kept in a separate SQL ledger; see
[Experiments](experiments.md).

## Writes

A write request carries upserts or deletes for one source under a
`request_id`, at most 10,000 rows. Larger imports are split into separate
requests, each accepted on its own. Resending the same request ID with the same
payload returns the original receipt within Escapement's retry window; a
different payload under that ID is a conflict.

A receipt means the write is durable, not yet visible. The server waits up to
`wait` seconds for it to publish; `wait=0` returns at acceptance, and a timeout
leaves the write pending, not rejected. A full inbox or an unavailable engine
answers 503 with `Retry-After` before anything commits. The client resends for
up to `retry_for` seconds (60 by default; drivers allow 5 minutes).
Drivers insert with `wait=0`, so they move at the pace of acceptance, not of
publication; see [Drivers and the engine](drivers.md#drivers-and-the-engine).

Each reading is a finite number or text. A stream's `value_kind`, in the graph,
decides how a written value is stored; see [Values](values.md).

## Reads

Times are UTC nanoseconds and ranges are half-open. A read uses one snapshot or
an explicit epoch throughout its pages, and a `DataObject` reads all its streams
at one epoch. `after=<sequence>` first waits until the derived values reflect
that receipt, so a writer can read its own data and what it feeds. Stream counts and time bounds come from the
engine's statistics without reading rows.

(historical-stream-metadata)=
### Historical stream metadata

The catalog published with an epoch records its point-to-stream links,
replacement stages, units, and value kinds. For example, if a stream becomes
numeric after publishing a text reading, a read at the earlier cataloged epoch
still defaults to text.

The initial epoch has an empty catalog. Point links, units, replacement stages,
and value kinds become available when their catalog publishes.

An open Arrow response keeps its epoch readable until it closes. A lazy
`DataObject` can outlive the retention window, so materialize it while its
epoch is available.

## Transforms

A reload compiles every configured transform into one complete plan. Acquirium
runs each input's query against the graph, including the output metadata of
the transforms it names, in dependency order. Escapement validates the concrete plan and rejects cycles and outputs with two
owners. A dry run estimates the work an activation would trigger.
[Transform inputs](../reference/transforms/inputs.md) describes the
query rules and scopes; [installing transforms](../reference/transforms/deploying.md) how to preview a change.

The active plan records the declarations and the output graph. Once the plan
publishes, Acquirium projects its output metadata into the graph. A restart
rebuilds that projection from the active plan. Each activation has its own
retry identity, so returning to an earlier plan activates it again.

Failure status is stored with the values, so it survives restart along with
the outputs it retains. A pass with a failed instance still publishes: the
engine leaves that instance's outputs, and the instances downstream of it, at
their last values and commits everything else. [Derived stream updates](transforms.md#published-snapshots-and-failure-recovery)
explains why, and [failure and recovery](../reference/transforms/deploying.md#failure-and-recovery)
lists the statuses and how to retry.

Shutdown waits up to `drain_timeout` seconds for pending writes to publish.
Escapement cannot interrupt a running calculation, so one still running at the
deadline is left to the process's exit. Writes that were accepted but not
published stay in the inbox and are processed at the next start after a crash
or a database failure.

Graph edits commit before the corresponding catalog and plan publish. If
reconciliation fails, the graph edit still stands and transform inspection reports
the error. `GET /engine/snapshot` reports whether the published plan has caught
up to the graph with `plan_current`, and with `evaluated` which source epoch
the derived values reflect.

## Limits

Escapement keeps current readings whatever their timestamp, and prior versions
of corrected readings for the configured `retention`, 30 days by default. Set
`retention = "none"` to keep every version.

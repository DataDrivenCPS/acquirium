---
title: Escapement core
---

Escapement is Acquirium's time-series store and execution engine. The
server owns one engine with background epoch and refresh workers. The default
store is `escapement-epoch.duckdb` under the data directory. Set `engine_path`
to use another file or a PostgreSQL URL.

The engine keeps a durable inbox of accepted writes and plan activations. Each
epoch applies the next run of accepted requests, evaluates the affected
synchronous app groups in dependency order, and commits source values, derived
values, version history and progress together. While an epoch runs, readers see
the last published one.

Acquirium owns everything semantic: the graph and its ontology inference,
stream registrations, app compilation, unit resolution, and the HTTP and Python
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
at one epoch. `after=<sequence>` waits for that receipt to publish first, so a
writer can read its own data. Stream counts and time bounds come from the
engine's statistics without reading rows.

(historical-stream-metadata)=
### Historical stream metadata

The catalog published with an epoch records its point-to-stream links,
replacement stages, units, and value kinds. For example, if a stream becomes
numeric after publishing a text reading, a read at the earlier cataloged epoch
still defaults to text.

Epochs from before the first catalog can use the current graph for point links
and value kinds. To read a known physical stream at one of those epochs, pass
its stream URI with `view="stored"` and an explicit `value_mode`. Use `"text"`
for text readings or `"coalesce"` to get every reading as text.

On Escapement 0.1.3, Acquirium records each catalog's accepted request sequence
in `stream-catalogs/history.sqlite3`. On restart it replays any interrupted
catalog request under its original ID before serving reads. An open Arrow
response keeps its epoch readable until it closes. A lazy `DataObject` can
outlive the retention window, so materialize it while its epoch is available.

## Apps

A deploy compiles every app declaration into one complete plan. Acquirium
resolves `outputs_of()` links and SPARQL selections with declared dependencies
in dependency order. Saved unscoped SPARQL selections still use repeated
compilation against candidate output metadata until their bindings stabilize.
Escapement validates the concrete plan and rejects cycles and outputs with two
owners. A dry run estimates the work an activation would trigger.
[App inputs](../reference/apps/inputs.md#input-selections) describes the
selection rules and how to preview a change in scope.

The active plan records the declarations and the output graph. Once the plan
publishes, Acquirium projects its output metadata into the graph. A restart
rebuilds that projection from the active plan. Each activation has its own
retry identity, so returning to an earlier plan activates it again.

A failed function retains its last successful outputs. Downstream operators of
a failed synchronous function are blocked, while source data and independent
branches continue publishing. Readers of an asynchronous function continue
using its published outputs.
Failure status is committed with the values and survives restart.
[How derived streams stay current](apps.md#published-snapshots-and-failure-recovery)
describes freshness and recovery; [app deployment and recovery](../how-to/check-deploy-apps.md#recovery-from-a-failed-calculation)
shows how to retry.

Shutdown waits up to `drain_timeout` seconds for pending writes to publish.
Escapement cannot interrupt a running function, so one still running at the
deadline is left to the process's exit. Writes that were accepted but not
published stay in the inbox and are processed at the next start after a crash
or a database failure.

Graph edits commit before the corresponding catalog and plan publish. If
reconciliation fails, the graph edit still stands and app inspection reports
the error. `GET /engine/snapshot` reports whether the published plan has caught
up to the graph with `plan_current`.

## Change feed

`GET /engine/changes` derives signed changes from Escapement's stored versions, so a consumer
can follow every committed source and derived change and resume after a
restart. [Consume streaming changes](../how-to/consume-streaming-changes.md)
describes how to use it.

## Limits

Escapement stores current values and reading history in DuckDB or PostgreSQL.
Acquirium keeps history by default.

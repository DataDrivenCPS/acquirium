---
title: Escapement core
---

Escapement is Acquirium's time-series store and execution engine. The
server owns one engine. The default `escapement` directory under the data
directory contains a DuckDB catalog and immutable Parquet files.
Point `engine_path` at another directory to change its location.

Source publication and derived evaluation run separately. A durable receipt
identifies an accepted request. Wait for evaluation with `client.wait(receipt)`
or include outstanding builds with `client.wait(receipt, built=True)`.

Acquirium owns everything semantic: the graph and its ontology inference,
stream registrations, transform compilation, unit resolution, and the HTTP and Python
interfaces. Stream registrations live in RDF. The server rebuilds its reference lookup
whenever the graph changes. Experiment records are kept in a separate SQL ledger; see
[Experiments](experiments.md).

## Writes

A write request carries upserts or deletes for one source under a
`request_id`, at most 10,000 rows, or 260,000 for an Arrow table. Larger
imports are split into separate requests, each accepted on its own. The client
and the file drivers split a large table into requests of at least 130,000
rows. DuckDB writes inserts of that size straight to its compressed storage.
It first logs smaller ones uncompressed, so an import in small requests writes
more than twice as much to disk. Resending the same request ID with the same
payload returns the original receipt within Escapement's retry window; a
different payload under that ID is a conflict.

An accepted receipt confirms durability. Its `published` field tells you whether source data is visible. The server waits up to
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
at one epoch. In Python, `stream.dataframe(after=result)` waits for live
evaluation through every request in a write. Pass one receipt or a saved
sequence number to wait through just that request.
See [Wait for a write](../reference/client/transforms.md#wait-for-a-write). Stream counts and time bounds come from the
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

A failed calculation retains its last successful outputs. Downstream instances of
a failed transform are held while source data and independent branches
continue publishing.
Failure status is committed with the values and survives restart.
[How derived streams stay current](transforms.md#published-snapshots-and-failure-recovery)
describes freshness and recovery; [transform installation and recovery](../how-to/check-deploy-transforms.md#recover-from-a-failed-calculation)
shows how to retry.

Shutdown waits up to `drain_timeout` seconds for pending writes to publish.
Escapement cannot interrupt a running calculation, so one still running at the
deadline is left to the process's exit. Writes that were accepted but not
published stay in the inbox and are processed at the next start after a crash
or a database failure.

Graph edits commit before the corresponding catalog and plan publish. If
reconciliation fails, the graph edit still stands and transform inspection reports
the error. `GET /engine/snapshot` reports whether the published plan has caught
up to the graph with `plan_current`.

## Retention

Readings stay available regardless of age. Corrections replace the value
at the same timestamp. Escapement can remove superseded versions after
30 days once readers and calculations release them.

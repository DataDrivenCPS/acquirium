---
title: Copy stored readings
---

Use the destination release’s `acquirium migrate` to move registered raw
streams and their stored readings to a fresh server. Both running servers
must use the Escapement 0.5 storage format. Start the destination with the
updated configuration and application code before copying. The command
does not install software, convert an [earlier storage format](storage-migrations.md)
or change the source server.

## The command

```sh
acquirium migrate --from source.toml --to destination.toml [--dry-run] [--workers N] [--retries N]
                  [--on-conflict fail|keep|overwrite]
```

Connects to the two running servers identified by the configuration files.
Use `--dry-run` to check the endpoints and count the source streams and
readings without writing. `--workers N` processes up to N streams at once
and defaults to one. `--retries N` repeats a server check or one stream's
step up to N times after a lost connection, a timeout, or a 502, 503, or 504
answer, and defaults to three. `--on-conflict` chooses what to do when the
two servers hold different readings at one timestamp, and defaults to `fail`.
See [Conflicting readings](#conflicting-readings).

## Copying a deployment

1. Fence writes from drivers and clients on both servers. Wait for accepted
   writes to publish. The initial pending-write check takes no lock.
2. Use separate storage and TOML files for the two servers. You can resume
   a copy into a destination that already has live readings. Give the
   servers different ports, such as `8000` and `8001` on the same machine.
   Run one copier at a time. Installed transforms and historical builds
   can keep running. The copier counts and compares physical stored readings
   independently of canonical replacements. Derived and experiment streams
   are excluded. Normal ingestion triggers the applicable transforms.
3. In the Escapement environment, check the endpoints and row counts first.
   Then run the copy.

```sh
acquirium migrate --from source.toml --to destination.toml --dry-run
acquirium migrate --from source.toml --to destination.toml
```

Use `--workers 4` to process up to four streams at once. The default is one
worker. The default policy completes all stream comparisons in preflight before
registering streams or writing readings. It then copies and verifies
independent streams concurrently. After a lost connection, a timeout, or a
502, 503, or 504 answer, the command waits and repeats the failed step: the
server checks, one stream's preflight or copy, or the stream registration.
A repeated copy compares that stream again first, so it writes only what
the failed attempt did not publish. Waits start at one second and double up
to 30 seconds. `--retries N` sets the number of repeats per step, three by
default. `--retries 0` stops at the first error. Conflicts and changed
counts are never retried. If a copy still fails, active streams can
finish before the command exits. Rerunning the migration checks what was
published and fills any remaining gaps. Each worker opens its own HTTP
sessions, so higher worker counts increase concurrent load on both servers.

Each server exports numbers and text together in timestamp order.
Each worker retains up to ten request
batches of expected rows plus reader buffers. This bounds row count, while
memory also depends on text size. After publication the copier verifies
each chunk by timestamp, value and kind, including values kept under `keep`.

The destination defers the first Parquet seal of source spans until every
stream has been verified and live evaluation has caught up. An interruption
leaves that deferral in place across restarts. Rerun the copy even if every
row arrived. A successful run releases it even with no remaining gaps.
Historical builds can still be in progress.

Each file identifies its server through `[driver]`'s `server_url` and
`server_port`, or `[server]`'s `host` and `port`. Substitute the paths
to your configurations. The command stops if a source reading has no
value or the exported row count disagrees with the source count.

## Conflicting readings

A conflict is a timestamp where the destination already holds a different
reading than the source server. A numeric reading and a text reading at the
same timestamp also conflict, as do `1.0` and `"1.0"`. `--on-conflict` decides
what happens:

- `fail` (the default) compares every populated stream before registering
  streams or writing readings, and stops at the first conflict with its
  stream and timestamp. Nothing is written.
- `keep` leaves the destination reading and copies the rest of the stream.
- `overwrite` replaces the destination reading with the source reading and
  verifies the result.

With `keep` or `overwrite` a conflict cannot stop the run, so the command
skips the global preflight. Each stream is compared when its copy begins,
and streams start copying without waiting for every other stream to be
checked. The comparison still reads both servers, so a stream that already
matches is never written again. The output counts the readings kept or
overwritten for each stream and in total. A dry run with either policy
reports how many conflicts it found.

Use `overwrite` when the source server is authoritative, for example when
an earlier attempt or a test wrote different values to the destination.
Use `keep` when the destination holds later corrections. Overwriting a
reading in a span the destination has already sealed rewrites that span's
Parquet group. Readings in spans it has not sealed stay in DuckDB until the
migration is verified. Destination-only readings are kept under every policy.
Registration metadata that differs, such as a stream's value kind or a
property's unit, always stops the run.

The copy retains source IDs, stream names and property links, value kinds,
stored units, quantity kinds, timestamps, and numeric or text values. A stream
linked to several properties is copied and counted once, with all its links.
The copy covers raw readings from registered streams. Load the plant
model and other graph data separately.
Keep the source backup for experiment runs, artifacts, logs, and older
versions of corrected readings.

## Rolling back

Back up and test restoring the whole closed directory, including the
graph, ledger and all reading segments. Until the destination accepts its
first post-copy write, the paused source
server, with its configuration, release and storage, is a safe fallback.

Once the destination may have accepted a write, including a request that
timed out, the source server is stale. To fall back after that, replay every
write the destination accepted to the source server in its original order,
from a record of each write's source, request ID and payload, and verify the
result. If you cannot account for every write, keep writes paused and recover
the destination instead.

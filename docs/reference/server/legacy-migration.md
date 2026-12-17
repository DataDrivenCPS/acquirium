---
title: Copy legacy readings
---

`acquirium migrate` copies registered raw streams and their current stored
readings between two running servers. The legacy server uses the backend in
its own configuration. The command reads its HTTP API and writes through
the destination Escapement server's ingest API. The source can run an older
Escapement release or a pre-Escapement release such as Acquirium v0.4.1.

## The command

```sh
acquirium migrate --from legacy.toml --to escapement.toml [--dry-run] [--workers N] [--retries N]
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

1. Start the source using the Acquirium release that last wrote its storage.
   Pause ingestion. If it uses Escapement, wait for its accepted writes
   to publish before copying. To copy from a backup, point a copy of
   the legacy configuration at the backup and remove its `[[drivers]]`
   and `[[transforms]]` entries before starting it.
2. Use a separate TOML file for the destination server. Use fresh storage
   when the release requires a new Escapement layout. To resume a copy,
   you can reuse a destination that already has live readings. Give the
   servers different ports, such as `8000` and `8001` on the same machine.
   Pause destination ingestion and keep transforms uninstalled until verification
   finishes.
3. In the Escapement environment, check the endpoints and row counts first.
   Then run the copy.

```sh
acquirium migrate --from legacy.toml --to escapement.toml --dry-run
acquirium migrate --from legacy.toml --to escapement.toml
```

Use `--workers 4` to process up to four streams at once. The default is one
worker. The command completes all stream comparisons in preflight before
registering streams or writing readings. It then copies and verifies
independent streams concurrently. After a lost connection, a timeout, or a
502, 503, or 504 answer, the command waits and repeats the failed step: the
server checks, one stream's preflight or copy, or the stream registration.
A repeated copy compares that stream again first, so it writes only what
the failed attempt did not publish. Waits start at one second and double up
to 30 seconds. `--retries N` sets the number of repeats per step, three by
default; `--retries 0` stops at the first error. Conflicts and changed
counts are never retried. If a copy still fails, active streams can
finish before the command exits. Rerunning the migration checks what was
published and fills any remaining gaps. Each worker opens its own HTTP
sessions, so higher worker counts increase concurrent load on both servers.

A small test copy produced this output.

```text
Found 2 raw streams and 3 legacy rows.
Skipped 1 legacy rows with no value for gateway/temperature.
Verified 2 readings in 2 destination streams.
Skipped 1 legacy rows with no value in total.
```

Each file identifies its server through `[driver]`'s `server_url` and
`server_port`, or `[server]`'s `host` and `port`. Substitute the paths
to your configurations. The initial legacy count includes rows with no
value: a null, or text that is empty or only whitespace. The command
reports those rows as skipped and verifies that every remaining legacy
reading is present in the destination.

To retry an interrupted copy, pause ingestion and rerun the command with the
same source and destination. For each stream, the command skips matching
readings, fills gaps in the legacy history, and keeps destination-only
readings, including newer live data.

## Conflicting readings

A conflict is a timestamp where the destination already holds a different
reading than the legacy server. A numeric reading and a text reading at the
same timestamp also conflict, as do `1.0` and `"1.0"`. `--on-conflict` decides
what happens:

- `fail` (the default) compares every populated stream before registering
  streams or writing readings, and stops at the first conflict with its
  stream and timestamp. Nothing is written.
- `keep` leaves the destination reading and copies the rest of the stream.
- `overwrite` replaces the destination reading with the legacy reading and
  verifies the result.

With `keep` or `overwrite` a conflict cannot stop the run, so the command
skips the global preflight. Each stream is compared when its copy begins,
and streams start copying without waiting for every other stream to be
checked. The comparison still reads both servers, so a stream that already
matches is never written again. The output counts the readings kept or
overwritten for each stream and in total. A dry run with either policy
reports how many conflicts it found.

Use `overwrite` when the legacy server is authoritative, for example when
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
For populated legacy streams with no kind in RDF, the default read's Arrow
type tells migration whether the legacy store inferred a numeric kind.
The copy covers raw readings from registered streams. Load the plant
model and other graph data separately. Install the updated transforms to rebuild derived readings.
Keep the legacy backup for experiment runs, artifacts, logs, and older
versions of corrected readings.

## Rolling back

Never point a new Escapement release at the legacy store or upgrade it in
place. Until the destination accepts its first write, the paused legacy
server, with its configuration, release and storage, is a safe fallback.

Once the destination may have accepted a write, including a request that
timed out, the legacy server is stale. To fall back after that, replay every
write the destination accepted to the legacy server in its original order,
from a record of each write's source, request ID and payload, and verify the
result. If you cannot account for every write, keep writes paused and recover
the destination instead.

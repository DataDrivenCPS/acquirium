---
title: Rehearse an Escapement directory migration
---

Start with a **fresh data directory**. Keep the old binary, configuration,
graph, experiment ledger, store and WAL together in a verified backup. A
server that understands the old layout must serve its published readings.
Never point the new engine at the old file or try to upgrade it in place.

## Run the disposable check

Use a checkout with the layout 10 consumer changes. The fixture reads
`src/acquirium/migration.py` from Git commit
`2fd4e65143742a3b15527e493b62411ebb911585` into a temporary directory.
It invokes that revision's `migrate_readings` with the checkout's client.
The beta also includes `acquirium migrate`. The rehearsal pins the external tool for reproducibility.

For an offline check, set `WHEEL` to the candidate Escapement wheel and
`DEPS` to an existing compatible Python 3.12 site-packages directory with
Acquirium's test dependencies. Use a fresh virtual environment. Put the
checkout and dependencies on its search path so the engine's Python
workers can import them too. Set `CONSUMER_SRC` to the absolute path of
another checkout's updated `src` directory to test before integration.

```sh
export UV_PROJECT_ENVIRONMENT="$(mktemp -d)/venv"
uv venv --offline --python 3.12.14 "$UV_PROJECT_ENVIRONMENT"
uv pip install --offline --python "$UV_PROJECT_ENVIRONMENT/bin/python" --no-deps "$WHEEL"
printf '%s\n' "${CONSUMER_SRC:-$PWD/src}" "$DEPS" > \
  "$UV_PROJECT_ENVIRONMENT/lib/python3.12/site-packages/fixture.pth"
sha256sum "$WHEEL"
uv run --offline --no-sync python -B -c \
  'import acquirium, escapement, sys; print(sys.version, acquirium.__file__, escapement._native.__file__)'
uv run --offline --no-sync python -B -m pytest -q tests/rehearse_layout10.py
```

Expect two passes. Both servers run in process with the same installed
wheel. The check uses one migration worker because both HTTP clients
share a test application. It does not exercise a historical binary, a
live network connection, parallel copying or a production cutover.

## What to compare

1. Fence writes at both ends. Wait for accepted requests to publish,
   check for faults, and record the source watermark. Keep transforms
   uninstalled on the destination through preflight, copy and verification.
2. Dry-run and then copy registered raw streams through the ordinary Arrow
   ingest path. The fixture defers the first source seal across the import
   interval. It reruns the copy, checks that no new requests were admitted,
   waits for evaluation, advances the import watermark and flushes. Advance
   only after **every stream** is complete through the specified time.
3. Compare typed values by stream name and UTC nanosecond timestamp. The
   fixture checks four current readings, including text `007`, duplicate
   upserts reduced to the last value, a gap and a property link. Migration
   starts new receipt and epoch sequences. Prior versions remain in the
   old backup. Preserve plant metadata, experiment data, logs, configuration
   and transform code separately.
4. Reinstall the required transforms, wait for builds and check for failures.
   The fixture verifies an hourly sum of 12 and an absent retired output.
   After restart it corrects a sealed reading from 5 to 13, verifies the
   rebuilt sum of 20, then reads the former sum at the prior epoch.
5. Test a separate engine backup at a relocated path with the original
   unavailable. Preserve the matching graph and ledger. The backup must
   retain the published epoch, historical values, receipt identity and
   the request's application epoch. The second test temporarily withholds
   a disposable segment, verifies a correction remains queued, and checks
   startup refusal until the file returns. Reopen must apply the same receipt.

## Rollback boundary

Before any destination write is acknowledged after cutover, verified old
storage can serve the original route. The fixture opens a full offline
copy to verify this. Once a new write is acknowledged,
fence again and reconcile **every acknowledged delta** to the fallback
through a verified external path. Recheck the watermark, source values,
build completion and derived results before switching. This fixture replays
one correction by request ID through the fallback's ingest API. If the
full delta set cannot be replayed and verified, keep writes paused and
recover the new store. A stale backup cannot serve as a safe fallback.

## Exercise an older source

For a cross-version check on Linux, set `LEGACY_DEPS` to the absolute
path of a read-only Python 3.12 site-packages directory containing a
layout 8 engine and its compatible dependencies. Keep the candidate
environment above for the destination. The following commands stage
only archived source and test helpers in another disposable environment.

```sh
legacy="$(mktemp -d)/legacy"
uv venv --offline --python 3.12.14 "$legacy"
git archive 2fd4e65143742a3b15527e493b62411ebb911585 \
  src/acquirium tests/epoch_helpers.py tests/transform_helpers.py tests/transform_calculations.py \
  | tar -xf - -C "$legacy"
printf '%s\n' "$legacy/src" "$legacy" "$LEGACY_DEPS" > \
  "$legacy/lib/python3.12/site-packages/fixture.pth"
export LEGACY_PYTHON="$legacy/bin/python"
uv run --offline --no-sync python -B -m pytest -q tests/rehearse_layout8.py
```

The child creates a closed layout 8 backup including the graph and ledger.
The fixture blocks writes to the old HTTP endpoints during the copy and
probes the fence. It loses the reply for a bulk write, restarts the
destination, resumes the copy and checks all 20,035 current readings
across three streams. It rebuilds the sum and opens a separate copy of
the backup before simulating the first write on layout 10.

The sole writer records five operations with stable request IDs, including
a delete and a full stream replacement. After restarting layout 10 the
test retrieves the original sequences by retrying identical requests.
It rejects missing, repeated and reordered sequences and changed payloads.
It interrupts recovery after two operations, restarts the fallback,
replays all five and checks every value and the sum after another restart.

## Applying the boundary to a deployment

- If a backup has more accepted than applied requests, stop. A copy of
  the published rows omits those outstanding requests. Use a drained,
  verified backup and preserve the original log for reconciliation.
- For the simplest cutover, keep all producers paused through validation.
  Keep the legacy service fenced and available for a read-only rollback.
  Once any new write could have been admitted, including a timed-out
  request, treat the old service as stale.
- Reconcile from an independent durable record of every write, with
  the source, request ID, exact payload, operation and original order
  for each chunk. Account for every sequence, including any non-write
  operations. A fresh forward migration can preserve destination-only
  rows and cannot reverse a delete. Never infer completeness from a
  count or from equal receipt numbers across the two stores.
- The fixture uses local JSON files, one writer and recent receipts.
  It does not provide a production journal, enforce a deployment-wide
  fence or handle expired request identities. If complete replay cannot
  be established, keep writes paused and recover layout 10. Preserve
  all accepted work beyond the restore point.

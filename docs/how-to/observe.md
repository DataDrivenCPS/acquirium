---
title: Check a server and follow a deployment
---

Run `acquirium status` for a server overview, `acquirium transform inspect NAME`
for one calculation, and `acquirium status --verbose` for versions, settings,
and memory. Each call takes a fresh sample; an incomplete sample still shows
known faults. Use **history** for plan changes and **activity** for recorded
calculation outcomes.

## Start with the symptom

Suppose a building sends temperature readings through a driver named
`thermometer` into `building/temperature`. A calculation named `hourly-mean`
averages those readings, and `anomaly-score` flags unusual hours:

```text
thermometer ──► building/temperature ──► hourly-mean ──► anomaly-score
```

Replace these example names with the ones on your server.

| What you see | What to check |
| --- | --- |
| A chart stopped updating | Run `acquirium driver inspect thermometer` and compare the last delivery with stream freshness below. |
| Results are arriving late | Run `acquirium status --watch`. Check whether pending writes and background builds are decreasing. |
| One calculation stopped | Run `acquirium transform inspect anomaly-score`. Look for a failure, missing input, or paused upstream calculation. |
| A calculation needs to wait for a quieter period | Pause it as shown below. Other calculations keep running. |
| Memory use is rising | Run `acquirium status --verbose` to see which processes are using memory. |

A driver can succeed while delivering old timestamps. Check the latest event
time and age on the stream directly:

```python
temperature = acq.stream("building", "temperature")
reading = acq.freshness([temperature])[str(temperature)]
print(reading.latest, reading.age)
```

```text
2026-12-17 12:00:00+00:00 0:04:12.318042
```

## Pause one calculation

To defer scoring while keeping hourly averages current, pause `anomaly-score`
(use `acquirium transform list` to check installed names):

```sh
acquirium transform pause anomaly-score --wait
acquirium transform inspect anomaly-score
```

```text
Temperature readings ──► hourly-mean ──► anomaly-score
still arriving          still updating   paused
```

Pausing applies to every scope of `anomaly-score`. In-flight work finishes
before `--wait` returns, previous scores stay readable, and downstream readers
wait too. If interrupted, check `acquirium transform list` to see whether the
pause took effect.

```sh
acquirium transform resume anomaly-score
acquirium transform list --watch
```

Resuming starts catch-up; watch until the calculation is current (Ctrl+C exits
only the viewer). A pause survives restarts and reloads unless you remove the
transform from `acquirium.toml`.

## Read status output

Suppose the hourly temperature chart stopped at noon. These four `status`
excerpts trace the problem on `thermometer`:

**What failed?** The driver is still running, but its latest collection attempt
failed. Check the sensor connection first.

```console
$ acquirium status
  thermometer   degraded
ERROR  driver thermometer  Latest collection failed
```

Run `acquirium driver inspect thermometer` for `Last error`, `Last success`,
and any unit conflicts.

**Would a monitoring script catch it?** Add `--check` so errors return exit
code `1`:

```console
$ acquirium status --check
ERROR  driver thermometer  Latest collection failed
$ echo $?
1
```

**Is the server catching up?** Once collection resumes, watch the pending queue
drain across refreshes:

```console
$ acquirium status --watch
Refreshing every 2s
Pending writes and requests   18
…
Pending writes and requests   3
```

**What resources is the server using?** If lag persists, check worker settings
and resident memory per process:

```console
$ acquirium status --verbose
  live_workers   2 (default)
  build_workers   2 (default: same as live_workers)
  Server PID 4821        RSS 384.0 MiB current, 512.0 MiB peak
```

## Check an unattended server

```sh
acquirium status
acquirium status --watch -n 5
acquirium status --check --json > observation.json
case $? in
    0) echo "No operational errors reported" ;;
    1) echo "Inspect errors in observation.json" ;;
    2) echo "Check command arguments" ;;
    3) echo "Check reachability and unavailable sections" ;;
esac
```

```python
import acquirium as aq

acq = aq.Acquirium(health_timeout=None)  # make status the first request
report = acq.status()
print(report.observed_at, report.reachable, report.unavailable)
for issue in report.issues:
    print(issue["severity"], issue["component"], issue["name"], issue["message"])
# In a script, use raise SystemExit(report.exit_code(check=True)).
```

Each request samples engine progress, transforms, drivers, actors, and startup
independently, so concurrent writes can advance between sections. Check
`report.engine` (`published`, `evaluated`, `eligible`) and `report.errors`.
Pauses are informational, unit conflicts are warnings, and pending builds are
normal progress. Unavailable sections take precedence over faults in
`exit_code(check=True)` (see [`acquirium status`](../reference/server/cli.md#acquirium-status)).

### Check memory and settings

Run `acquirium status --verbose` or `report = acq.status(verbose=True)` to
compare client and server versions, worker counts, and `duckdb_memory_limit` in
`report.resources`. `report.memory["server"]` reports current and peak RSS in
bytes; `report.memory["descendants"]` lists each child process (adding them can
double-count shared pages). Review text and JSON before sharing, as error
messages can reveal sensitive details. Increase `--watch` intervals on busy
hosts—stream freshness and reading history are separate explicit calls.

## Deploy and follow calculations

Reload installs the configuration and returns a `Deployment` handle while
background builds continue:

```sh
acquirium reload --dry-run
acquirium reload --wait --timeout 300
acquirium transform inspect hourly-mean --scope urn:building:hall --watch -n 0.5
```

Repeat `--wait` on the **installing** `reload` call—reloading an unchanged
configuration has no new work to wait for.

```python
deployment = acq.reload()
print(deployment.added, deployment.changed, deployment.removed, deployment.unchanged)
if not deployment.installed:
    print("Retry reload after publication:", deployment.status())
elif deployment.failed_actors:
    print("Fix actor setup and retry:", deployment.failed_actors)
else:
    result = deployment.wait(timeout=300)
    if result["state"] != "caught_up":
        print(result)  # inspect blockers or supersession
```

If `deployment.installed` is `False`, `deployment.receipt` holds the pending
plan sequence; once `deployment.status()["published"]` is true, run `reload()`
again to reconcile actors. Use `deployment.transforms["hourly-mean"].wait(timeout=60)`
to wait for all runnable scopes of one transform, or `acq.wait(result)` to wait for live evaluation of an entire write.
Use `acq.wait(result, built=True)` to include eligible historical builds.

A `TimeoutError` from `wait()` leaves server work running; you can call `wait()`
again on the same handle. See
[Observation handles](../reference/client/transforms.md#observation-handles)
for timeout, generation, and supersession details.

## Inspect a calculation in a notebook

```python
hourly = acq.list_transforms()["hourly-mean"]
print(hourly)                           # summary from the listing
before = hourly.status()                # fresh summary
for instance in hourly.instances(status="failed"):
    print(instance["scope"], instance["failure"])
for instance in hourly.instances(status="held"):
    print(instance["failure"]["by"], instance.get("paused_upstream"))

hall = hourly.instance("urn:building:hall")
print(hall.status())
print(acq.inspect_transform("hourly-mean", scope=hall.scope)["transform"]["definition"])
```

Handles hold only the client and the last observation—rerun the read cell to
refresh, and fetch a new `Instance` handle after a reinstall so `outputs`
reflects current ports.

```python
changes = hourly.history(after=0, limit=32)
activity = hourly.activity(scope=hall.scope)
versions = hall.outputs["mean"].history(start="2025-01-01", end="2025-01-02")
```

Use `scope=` and narrow event-time ranges when querying history or physical
reading versions (`versions`) on large archives; check `unavailable`,
`retention`, and `truncated` in the response.

```python
job = acq.recompute("hourly-mean", scopes=[hall.scope], start="2025-01-01", end="2025-01-02")
print(job.status())
done = job.wait(timeout=300)
again = acq.recomputation(job.request_id)
```

Check `skipped`, `superseded`, and `held_by` on each instance in the result.
Pending recomputations survive restart and can be reconnected by `job.request_id`.

## Check collection and event time separately

```python
driver = acq.drivers["thermometer"]
print(driver.last_attempt, driver.last_success, driver.last_rows)
print(driver.last_write, driver.last_error, driver.last_write_error)
refreshed = driver.status()

indoor = acq.stream("building", "temperature")
outdoor = acq.stream("building", "outdoor-temp")
for uri, reading in acq.freshness([indoor, outdoor], view="raw").items():
    print(uri, reading.observed_at, reading.latest, reading.age)
```

Driver activity comes from the current child process and resets on restart:
- A successful poll with zero rows updates `last_success` only when `collect()`
  returns an empty frame or `read()` calls `self.collection_result(rows=0)`.
- `last_write` records server admission, even if the driver delivered old timestamps.
- `acq.freshness(..., view="raw")` samples source event times at one snapshot
  (`None` if empty; negative `age` if timestamps are ahead of the clock). Use
  the default `"canonical"` view to inspect cleaned output freshness instead.

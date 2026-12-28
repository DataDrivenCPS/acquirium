---
title: Check a server and follow a deployment
---

Run `acquirium status` for a server overview. Use
`acquirium transform inspect NAME` for one calculation and
`acquirium status --verbose` for versions, settings and memory.
Each command takes a new sample.
An incomplete sample still shows known failures.
Use **history** for plan changes and **activity** for recorded calculation outcomes.

## Start with the symptom

Suppose a building sends temperature readings through a driver named
`thermometer`. A calculation named `hourly-mean` averages those readings.
Another calculation, `anomaly-score`, uses the averages to flag unusual
temperatures. Replace these example names with the ones on your server.

| What you see | What to check |
| --- | --- |
| A chart stopped updating | Run `acquirium driver inspect thermometer` and compare the last successful delivery with the latest reading below. |
| Results are arriving late | Run `acquirium status --watch`. Check whether pending writes and background builds are decreasing. |
| One calculation stopped | Run `acquirium transform inspect anomaly-score`. Look for a failure, missing input or paused upstream calculation. |
| A calculation needs to wait until a quieter period | Pause it as shown below. Other calculations can keep running. |
| Memory use is rising | Run `acquirium status --verbose` to see which processes are using memory. |

A driver can successfully deliver old readings. With `acq` connected to
the server, check the timestamp of the latest event in the building’s
temperature stream.

```python
temperature = acq.stream("building", "temperature")
reading = acq.freshness([temperature])[str(temperature)]
print(reading.latest, reading.age)
```

## Pause one calculation

To defer scoring while keeping hourly averages current, pause the calculation
that produces scores. Use `acquirium transform list` to find its installed name.

```sh
acquirium transform pause anomaly-score --wait
acquirium transform inspect anomaly-score
```

```text
Temperature readings ──► hourly-mean ──► anomaly-score
still arriving          still updating   paused
```

The pause applies to every instance of `anomaly-score`. Work in progress
finishes before `--wait` returns. Previous scores stay available. Calculations
that need new scores wait too. If you interrupt the command, check
`acquirium transform list` to see whether the pause took effect.

```sh
acquirium transform resume anomaly-score
acquirium transform list --watch
```

Resume starts catch-up. Watch until the calculation is current.
Ctrl+C closes the viewer. A pause survives a restart or reload unless
you remove the calculation from the configuration.

## Read status output

Suppose the hourly temperature chart stopped at noon. A driver named
`thermometer` collects the readings. Here are excerpts from four status
commands as you investigate.

**What failed?** The driver is still running, but its latest attempt to
collect readings failed. Check the sensor connection first.

```console
$ acquirium status
  thermometer   degraded
ERROR  driver thermometer  Latest collection failed
```

**Would a monitoring script catch it?** Add `--check` to make this failure
set the exit code. The shell prints it with `echo $?`.

```console
$ acquirium status --check
ERROR  driver thermometer  Latest collection failed
$ echo $?
1
```

**Is the server catching up?** Once collection resumes, watch the pending
count. Here it falls from 18 to 3 across two refreshes. Each refresh
replaces the previous screen.

```console
$ acquirium status --watch
Refreshing every 2s
Pending writes and requests   18
…
Pending writes and requests   3
```

**What resources is the server using?** If the backlog persists, check the
worker settings and current memory use. Here the server uses 384 MiB,
down from a peak of 512 MiB.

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

Each request samples engine progress, transforms, drivers, actors and startup
independently. Compare the published, evaluated and eligible
epochs in `report.engine`. Transform summaries include their own epoch.
Concurrent writes can advance the server between samples. A failed calculation
or storage fault appears in `report.errors`. Pauses are informational, unit
conflicts are warnings, and pending writes and builds are ordinary progress.
An unavailable section takes precedence over faults for the
[exit code](../reference/server/cli.md#acquirium-status). Inspect the
remaining facts before retrying. Printing the report makes no further
requests.

### Check memory and settings

Run `acquirium status --verbose` or call `report = acq.status(verbose=True)`.
Compare the client and server versions and check the effective worker
counts and DuckDB memory limit in `report.resources`.

`report.memory["server"]` gives current and peak resident memory in bytes.
`report.memory["descendants"]` shows current usage for each child process.
Adding those numbers can count shared pages twice. Check host memory and
swap to see how much room remains.

Review text and JSON before sharing them. Errors can reveal sensitive data.

A status observation reads current maintenance records, with additional work
for pending plan activations. A broad backfill can make a short summary more
expensive. Increase the watch interval on a busy host. Stream freshness and
historical readings are separate, explicit queries.

## Deploy and follow calculations

Installation publishes the configuration. Catch-up means selected
calculations have processed a fixed set of inputs. A status read alone
gives no guarantee about a particular write.

```sh
acquirium reload --dry-run
acquirium reload
acquirium transform list --watch
acquirium transform inspect cleaning --status failed --json
acquirium transform inspect cleaning --scope urn:building:hall --watch -n 0.5
```

For a script that needs the output, use `acquirium reload --wait --timeout 300`
on the **installing call**. Repeating an already installed configuration
has no changed work to wait for.

```python
deployment = acq.reload()
print(deployment.added, deployment.changed, deployment.removed, deployment.unchanged)
if not deployment.installed:
    print("Check publication before retrying", deployment.status())
elif deployment.failed_actors:
    print("Fix actor setup and retry", deployment.failed_actors)
else:
    result = deployment.wait(timeout=300)
    if result["state"] != "caught_up":
        print(result)  # inspect blockers or a superseded installation
```

A newly submitted request keeps its receipt even after installation. Check
`deployment.installed`. If publication exceeds the installation
wait, `deployment.receipt` holds the pending sequence. The actors still need
reconciliation. Check `deployment.status()["published"]` and retry reload
when published. A successful installation returns after adoption and actor
reconciliation, while history may still be building.

The wait covers changed runnable scopes and readers reachable through output
bindings through the activation epoch. Later writes leave that target fixed.
Readers only calculate when required. Unrelated maintenance records do not
count, though a long-running pass can occupy shared workers. A waiting or
ambiguous binding has no runnable instance. Inspect those counts separately.
Use `deployment.transforms["cleaning"].wait(timeout=60)` for all runnable
scopes of that transform alone, including unchanged scopes.

`wait()` checks progress automatically and returns a report for completion, blocked work, removal
or supersession. A timeout raises `TimeoutError` and leaves the server running.

A deployment that changes only East remains valid after an independent edit
to West in the same transform. Replacing a tracked scope, its input bindings,
bounds, calculation or a dependency it reads supersedes the wait. This holds
even if someone later restores the original definition. Changes to descriptive
annotations alone leave it valid. A transform wait covers **all** its scopes,
so either edit invalidates that observation's wait. A missing transform reports
`removed`. Restart discards these generations. Take a new observation after
restart. A reload with no runnable changes (including actor-only edits or
removals with no affected readers) has an empty target. Its wait can return
`caught_up` while a previous installation is still building.

Positive timeouts in deployment, transform and recomputation waits use elapsed
monotonic seconds. A terminal response decoded at the deadline counts. A
later response cannot establish success within the budget. Each request gets
the time left as its connection and read inactivity timeout. DNS, repeated
reads or decoding can delay return beyond that budget. Zero makes one ordinary
status request and never polls. `None` leaves the overall wait open. Ordinary
requests still have transport timeouts. Negative or nonfinite values are invalid.
You can wait again on the same handle. A recomputation timeout can carry
`status=None` if the first observation never arrived.

For a particular write use
`acq.wait(receipt)` or `acq.wait(receipt, built=True)`, which can include
other outstanding builds.

## Inspect a calculation in a notebook

```python
cleaning = acq.list_transforms()["cleaning"]
print(cleaning)                         # uses the listing
before = cleaning.status()              # a fresh summary
for instance in cleaning.instances(status="failed"):
    print(instance["scope"], instance["failure"])
for instance in cleaning.instances(status="held"):
    print(instance["failure"]["by"], instance.get("paused_upstream"))
hall = cleaning.instance("urn:building:hall")
print(hall.status())
print(acq.inspect_transform("cleaning", scope=hall.scope)["transform"]["definition"])
```

Rerun the read cell to refresh. Displaying an existing handle sends nothing
and never changes earlier results. A transform name follows a reinstall.
While absent, `cleaning.status()` returns `None`. Obtain a new instance handle
to bind the current output ports after a change.

```python
changes = cleaning.history(after=0, limit=32)
activity = cleaning.activity(scope=hall.scope)
versions = hall.outputs["temperature"].history(start="2025-01-01", end="2025-01-02")
```

History counts plan rows beginning and ending at each activation.
A single wide edit can
still return many rows to the server. A scope filter narrows the result there.
Activity can decode a whole pass note. Bound reading history by event time
as well as page size to limit work.
Each changed table includes one example per direction, with definition
digests for template rows. Use `scope=` to narrow bindings and instances.
An edit within one epoch differs from removal followed by a later install.
Activity summarizes pass notes for instances whose output or maintenance
record changed. A successful outcome after a failure is evidence of later
activity. The notes cannot establish every evaluation or the reason for a
recovery. By default these calls cover the last 32 epochs. Request more with
`cleaning.history(limit=500)`. Python fetches the range automatically and
keeps the first response’s upper bound as new writes arrive. Check
`unavailable` for missing notes and `retention` for the earliest readable
snapshot. Plan rows and pass notes can survive reading retention.
Reading versions belong to the physical stream lifetime at the selected
epoch. Narrow the event-time range when `truncated` is true.

```python
job = acq.recompute("cleaning", ranges=[("2025-01-01", "2025-01-02")])
print(job)
print(job.status())
done = job.wait(timeout=300)
again = acq.recomputation(job.request_id)
```

Check each instance for skipped or superseded ranges, pauses, failures and
`held_by`. Remaining windows are an estimated upper bound. A transport
exception means the observation failed. A `RecomputationFailed` exception
carries the recorded failure. Pending requests survive restart. Finished
requests disappear once retention passes the epoch that applied them.

## Check collection and event time separately

```python
driver = acq.drivers["meter"]
print(driver.last_attempt, driver.last_success, driver.last_rows)
print(driver.last_write, driver.last_error, driver.last_write_error)
refreshed = driver.status()
meter = acq.stream("meter", "power")
for uri, reading in acq.freshness([meter, acq.stream("meter", "flow")], view="raw").items():
    print(uri, reading.observed_at, reading.latest, reading.age)
```

Driver times come from the current child process. A successful poll can return
zero rows. A polling driver can return an empty frame from `collect()` or
call `self.collection_result(rows=0)` in `read()` to confirm an empty poll.
A hook that returns silently leaves the previous success time unchanged.
Raise on source failure. Acknowledgment means the server durably accepted a submission.
A driver can submit years-old data today. A silent event driver can have
unknown collection times and recent writes. Activity resets on restart.
A stopped driver can disappear from the listing.

Batch freshness uses one published snapshot and one client UTC observation
time. Empty streams return `None`. A future reading gives a negative age.
Corrections and deletions affect the next read. The default canonical view
uses the previous ready stage during a build. Select `raw` for source readings.
Choose your own reporting expectations. Routine status does no freshness scan.

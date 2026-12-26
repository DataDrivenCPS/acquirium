---
title: Check a server and follow a deployment
---

Use **status** for current state, **history** for plan changes and **activity**
for recorded calculation outcomes. Installation publishes the configuration.
Catch-up means selected calculations have processed a fixed set of inputs.
A status read alone gives no guarantee about a particular write.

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

Each request samples engine progress, transforms, drivers, actors, startup
and memory independently. Compare the published, evaluated and eligible
epochs in `report.engine`. Transform summaries include their own epoch.
Concurrent writes can advance the server between samples. A failed calculation
or storage fault appears in `report.errors`. Pauses are informational, unit
conflicts are warnings, and pending writes and builds are ordinary progress.
An unavailable section takes precedence over faults for the
[exit code](../reference/server/cli.md#acquirium-status). Inspect the
remaining facts before retrying. Printing the report makes no further
requests. Use [doctor](../reference/server/cli.md#acquirium-doctor) to check
versions and configuration. Select `--report` before sharing diagnostics
and review the resulting text for sensitive names.

`report.memory["server"]` gives current RSS and the process lifetime peak
in bytes when available. `descendants` includes workers and other children,
with current RSS per PID. Shared pages can appear more than once. Peaks
from different processes may be reached at different times.

A status observation reads current maintenance records, with additional work
for pending plan activations. A broad backfill can make a short summary more
expensive. Increase the watch interval on a busy host. Stream freshness and
historical readings are separate, explicit queries.

## Deploy and follow calculations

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

`wait()` samples serially every two seconds by default. Use `interval=0.5` for
a shorter delay. It returns a report for completion, blocked work, removal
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
The DuckDB query selects one template and epoch page. A single wide edit can
still return many rows to the server. A scope filter narrows the result there.
Activity can decode a whole pass note. Bound reading history by event time
as well as page size to limit work.
Each changed table includes one example per direction, with definition
digests for template rows. Use `scope=` to narrow bindings and instances.
An edit within one epoch differs from removal followed by a later install.
Activity summarizes pass notes for instances whose output or maintenance
record changed. A successful outcome after a failure is evidence of later
activity. The notes cannot establish every evaluation or the reason for a
recovery. The default page covers the last 32 epochs. To continue forward
use `after=changes["through"]` until `through` reaches `latest`. Check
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
print(meter.latest_timestamp(), meter.age())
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

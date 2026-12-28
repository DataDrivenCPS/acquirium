# Inspect a running server

Run `acquirium status` to check the server configured in `acquirium.toml`.
Use `acquirium transform inspect NAME` for one calculation and
`acquirium status --verbose` for versions, resource settings and memory.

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
| Memory use is rising | Run `acquirium status --verbose` to identify which processes are using memory. |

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

## Check server health

Each command takes a new sample. An incomplete sample still shows known failures and identifies
missing observations. Intentional pauses are informational.

The server samples each component independently. Pending writes and
historical builds show progress. A failed actor setup, a process exit with
an error or a failed calculation needs attention. Check the named actor,
correct its configuration and retry `acquirium reload`. A failed actor
can coexist with a published plan and healthy actors.

| Exit | Meaning for a single status request |
| --- | --- |
| 0 | Complete sample, including progress. Without `--check`, inspect `errors` for faults. |
| 1 | `--check` found operational errors in a complete sample. |
| 3 | Unreachable server or missing facts, even if other components reported faults. |

Watch mode refreshes one frame at a time. Ctrl-C stops observation and
leaves server work running. Use a single request for JSON or check mode.

In Python, `sample = client.status()` captures the observation. Reading
`sample.issues`, inspecting `sample.unavailable` or printing the sample
makes no further requests.

Use [transform inspection](transform-deployment.md) to narrow down a
calculation. Listing transforms returns counts. Fetch individual scopes,
history or recorded activity explicitly. For input data, use
`client.freshness([stream])`. The age measures time since the latest
stored event and can be negative for future events. Empty streams have
no age. A successful driver poll alone says nothing about event time.

## Check versions and memory

Run `acquirium status --verbose` or call `client.status(verbose=True)`.
Compare the client and server versions, then check the effective worker
counts and memory settings. The server reports current and peak resident
memory. Each child shows current usage only. Adding these numbers can
count shared pages twice.

If the server is unreachable, you still see the client version. The command
exits 3. Review text and JSON before sharing them. Error messages can
contain sensitive data.

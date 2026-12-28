# Inspect a running server

Run `acquirium status` to check the server configured in `acquirium.toml`.
Use `acquirium transform inspect NAME` for one calculation and
`acquirium doctor` for versions, resource settings and reported problems.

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
| You need help diagnosing a failure | Run `acquirium doctor --report > report.md` and review the file before sharing it. |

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

## Check server health

```sh
acquirium status
acquirium status --check --json
acquirium status --watch --interval 2
```

Status and doctor use the same health rules. Each command takes a new
sample. An incomplete sample still shows known failures and identifies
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
makes no further requests. The server and its descendants report RSS
separately because they can share memory pages.

Use [transform inspection](transform-deployment.md) to narrow down a
calculation. Listing transforms returns counts. Fetch individual scopes,
history or recorded activity explicitly. For input data, use
`client.freshness([stream])`. The age measures time since the latest
stored event and can be negative for future events. Empty streams have
no age. A successful driver poll alone says nothing about event time.

## Collect diagnostics

```sh
acquirium doctor
acquirium doctor --transform anomaly-score --report > report.md
acquirium doctor --driver thermometer --report --json
```

Doctor collects version, storage and resource information with one
operational observation. The server records `observed_at` and the client
records `generated_at` on its own clock. Naming a driver or transform
adds one separate inspection that may reflect later changes. Doctor
requires the current diagnostics endpoint. A missing observation fails the command.

Without a reachable server, doctor still prints local facts and exits 1.
Report mode also works offline. It prints Markdown to standard output.
The shell redirection above saves it to `report.md`. Acquirium filters
common credentials, paths and readings. Review names and free text for
sensitive details before sharing. Ordinary JSON diagnostics may contain
sensitive configuration details. Nothing is sent to an issue tracker.

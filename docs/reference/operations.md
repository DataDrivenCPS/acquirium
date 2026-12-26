# Inspect a running server

Start with a single observation. For example, run these commands against
the server configured in `acquirium.toml`.

```sh
acquirium status
acquirium status --check --json
acquirium status --watch --interval 2
```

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
acquirium doctor --transform score --report
acquirium doctor --driver meter --report --json
```

Doctor collects version, storage and resource information with one
operational observation. The server records `observed_at` and the client
records `generated_at` on its own clock. Naming a driver or transform
adds one separate inspection that may reflect later changes. Older
servers without a combined observation require separate requests.

Without a reachable server, doctor still prints local facts and exits 1.
Report mode can generate a report offline. It selects fields locally and
removes credentials, paths and numeric readings from error text. Check
names and free text before sharing. Ordinary JSON diagnostics may contain
sensitive configuration details. Nothing is sent to an issue tracker.

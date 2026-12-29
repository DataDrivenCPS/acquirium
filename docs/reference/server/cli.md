---
title: Command line
---

The `acquirium` command starts the server and manages what runs on it.
With uv, run it as `uv run acquirium ...`.

| command | what it does |
|---|---|
| [`acquirium server`](#acquirium-server) | start the server, with the drivers and transforms of the config file |
| [`acquirium migrate`](copy-readings.md) | copy raw readings between running servers, with a read-only preflight |
| [`acquirium actor list`, `actor logs` and `driver logs`](#inspect-child-processes) | inspect supervised children and follow their logs |
| [`acquirium driver start`](#acquirium-driver-start) | start the drivers of a config file on a running server |
| [`acquirium driver list`](#acquirium-driver-list) | list the drivers running on a server |
| [`acquirium driver inspect`](#acquirium-driver-inspect) | check activity and unit warnings |
| [`acquirium stream delete`](#acquirium-stream-delete) | preview or retire a source stream |
| [`acquirium stream list --deleted`](#deleted-stream-list) | check deletion history and progress |
| [`acquirium driver stop`](#acquirium-driver-stop) | stop one driver |
| [`acquirium transform list`](#acquirium-transform-list) | list the installed transforms |
| [`acquirium transform inspect`](#acquirium-transform-inspect) | show the details of one installed transform |
| [`acquirium transform pause` and `resume`](#pause-and-recompute) | hold a calculation or let it catch up |
| [`acquirium transform recompute` and `recompute-status`](#pause-and-recompute) | replay selected windows and follow the request |
| [`acquirium reload`](#acquirium-reload) | install the configured transforms and actors, or preview the change |
| [`acquirium status`](#acquirium-status) | sample operational progress and check for errors |
| [`acquirium config init`](#acquirium-config-init) | write a starter `acquirium.toml` |
| [`acquirium example init`](#acquirium-example-init) | create the files of the example plant |
| [`acquirium clear`](#acquirium-clear) | erase the stored data of a data folder |

Every command accepts `--help`. `acquirium --version` prints the installed
Acquirium, Escapement and Python versions from local package metadata. It
works offline and never contacts a server:

```text
$ acquirium --version
acquirium 0.4.1 (escapement-db 0.5.0b2, Python 3.12.14)
```

## Choosing the server

The `driver` and `transform` commands talk to a server that is already running.
They take the same three options to find it:

| option | meaning |
|---|---|
| `--config`, `-c` `<path>` | an `acquirium.toml`; the address is read from its `[driver]` section (`server_url`, `server_port`), else from its `[server]` section (`host`, `port`). Without the option, `./acquirium.toml` is used if it exists |
| `--server-url` `<str>` | server host. Default: `driver.server_url` of the config, else `server.host`, else `127.0.0.1` |
| `--server-port` `<int>` | server port. Default: `driver.server_port` of the config, else `server.port`, else `8000` |

## `acquirium server`

```bash
acquirium server [--config PATH] [--host HOST] [--port PORT] [--reload] [--workers N] [--verbose]
```

Starts the server, then the drivers and the transforms listed in the config file.
The command keeps running until it is stopped with Ctrl+C.

| option | meaning |
|---|---|
| `--config`, `-c` `<path>` | path to `acquirium.toml` (see [server configuration](configuration.md)) |
| `--host` `<str>` | host to listen on; overrides `server.host` |
| `--port`, `-p` `<int>` | port to listen on; overrides `server.port` |
| `--reload` | restart the server when the code changes, for development |
| `--workers`, `-w` `<int>` | number of worker processes. It must be 1, because the graph store can only be opened by one process |
| `--verbose`, `-v` | print DEBUG logs of Acquirium, including the time spent in each step of an insert and the engine's progress every 10 seconds |

If the config has `server.enabled = false`, no server is started.
The drivers of the config are sent to the server named in its `[driver]` section, as `acquirium driver start` does.

```bash
acquirium server --config acquirium.toml
```

## Inspect child processes

Run `acquirium actor list` to see configured actors and their process
status. For either kind of child, read its log by name.

```sh
acquirium actor logs heartbeat -f
acquirium driver logs meter -f
```

Omit `-f` for a single read. See [actor recovery](../actors.md#child-processes-and-recovery)
before restarting a failed actor.

## `acquirium driver start`

```bash
acquirium driver start CONFIG [--server-url HOST] [--server-port PORT]
```

Starts every `[[drivers]]` entry of `CONFIG` on a running server, then exits.
The drivers keep running on the server.

| argument | meaning |
|---|---|
| `CONFIG` | path to an `acquirium.toml` with `[[drivers]]` entries. Required |

The command exits with status 1 when the config has no drivers, when the server cannot be reached, or when a driver fails to start.

```bash
acquirium driver start acquirium.toml
```

## `acquirium driver list`

```bash
acquirium driver list [--config PATH] [--server-url HOST] [--server-port PORT]
```

Lists the drivers running on the server, or prints `No drivers running.`
A driver with an outstanding collection or write failure is `degraded`.

A driver whose declared unit contradicts a corrected unit stays `running`, and the list adds a note naming it; see [Units](../../explanation/units.md#drivers-that-disagree).

## `acquirium driver inspect`

```bash
acquirium driver inspect NAME [--json] [--config PATH] [--server-url HOST] [--server-port PORT]
```

Shows the driver's sources, collection activity and any unit disagreements.
Collection continues when the server keeps a corrected unit.

```text
Corrected units kept (readings still collected)
  rig/t
    Driver supplies    <http://qudt.org/vocab/unit/DEG_C>
    Server keeps       no unit
  Update the driver's declaration to match, or correct the unit again with Acquirium.correct_unit.
```

## `acquirium driver stop`

```bash
acquirium driver stop --name NAME [--config PATH] [--server-url HOST] [--server-port PORT]
```

Stops one driver.

| option | meaning |
|---|---|
| `--name` `<str>` | the driver name, as shown by `acquirium driver list`. Required |

## `acquirium stream delete`

```bash
acquirium stream delete STREAM [--source SOURCE] [--request-id ID] [--dry-run | --yes] [--verbose] [--json]
```

Stop collecting the channel first. A producer can recreate it after deletion.

Deletes a source stream: its registration, its links and generated property, and its current readings.
The command prints what the deletion would do, then asks before changing anything.
See [Deleting a stream](../../explanation/stream-lifecycle.md#deleting-a-stream) for what is removed and what stays.

| argument | meaning |
|---|---|
| `STREAM` | the `stream_name`, a `stream_uri`, or a point URI linked to one stream |
| `--source` `<str>` | the `source_id`. Required when several sources have the name |
| `--request-id ID` | reuse the printed ID when retrying a confirmed deletion with `--yes` |
| `--dry-run` | print the preview and change nothing |
| `--yes`, `-y` | delete without asking, with the impact at that moment |
| `--verbose` | list every affected transform instance, its ranges and what it depends on |
| `--json` | print the preview, or the deletion record, as JSON |

If the graph or the transforms changed while the prompt was open, the command prints the new preview and asks again.
New readings do not count.
The command exits with status 1 for a protected output, an ambiguous name
or a failed step. Retry with the same request ID to protect any replacement.

(deleted-stream-list)=
## `acquirium stream list --deleted`

```bash
acquirium stream list --deleted [--source SOURCE] [--json]
```

Lists deletion history, including names that may be in use again. Statuses are `Deleting` while one runs, `Failed` with its error, and `Deleted` once it completed.

```text
Deleted   lab/feed-temp  2026-12-17T09:40:11+00:00  drivers=-  request=0d6c…
Failed    lab/old-flow  2026-12-17T09:44:52+00:00  drivers=-  request=91f2…
          error: …
```

## `acquirium transform list`

```bash
acquirium transform list [--json] [--watch [-n SECONDS]] [--config PATH] [--server-url HOST] [--server-port PORT]
```

Lists the installed transforms with their status and how many instances are in each
status. Transforms whose instances are waiting or ambiguous, or that failed, are
listed too. Inspect one for binding warnings.

| option | meaning |
|---|---|
| `--json` | print the raw result instead of the summary |
| `--watch` | refresh counts by state until Ctrl+C. See [Watching progress](#watching-progress) |
| `-n SECONDS`, `--interval SECONDS` | delay between refreshes with `--watch` (default 2 seconds) |

## `acquirium transform inspect`

```bash
acquirium transform inspect NAME [--scope URI] [--status STATE] [--json] [--watch [-n SECONDS]] [--config PATH] [--server-url HOST] [--server-port PORT]
```

Shows the transform's declaration and each instance's scope, bindings, the stage
each input reads, output streams, and any warnings or failures (as JSON by
default; use `--watch` for a live summary table).

| argument or option | meaning |
|---|---|
| `NAME` | the transform name, as shown by `acquirium transform list`. Required |
| `--json` | print the raw result instead of the summary |
| `--scope URI` | select an exact scope |
| `--status STATE` | select `active`, `activating`, `backfilling`, `held`, `failed`, `paused`, `waiting` (unmatched), `ambiguous` or `pending` |
| `--watch` | show this transform's instances, with their activity bounds, until Ctrl+C |
| `-n SECONDS`, `--interval SECONDS` | delay between refreshes with `--watch` (default 2 seconds) |

### Watching progress

`--watch` displays the first result immediately and waits two seconds after
each refresh. Set the delay with `-n` or `--interval`. Use a positive number
of seconds, including fractions. Only one request runs at a time. For a
large deployment, increase the delay or watch a single transform.

```bash
acquirium transform list --watch -n 10
acquirium transform inspect cleaning --watch --interval 0.5
```

List shows counts. Inspect shows one row per matching instance. Use `--scope` and `--status` together or separately.

```text
Acquirium — Transform status                    Refreshing every 2s

Transform   Scope        Status       Active  Next window       Progress
cleaning    engineering  Backfilling  all     2025-03-15 10:00  2s ago
cleaning    library      Current      all     —                 —
cleaning    annex        Held         all     2025-03-15 08:00  —
cleaning    office       Failed       all     2025-01-04 12:00  —

1 current · 1 backfilling · 1 held · 1 failed

  cleaning / annex waits on readings / annex
  cleaning / office failed at 2025-01-04 12:00 – 2025-01-04 13:00: ValueError: no readings

Ctrl+C to exit
```

| Status | Means |
|---|---|
| Current | every window is built |
| Activating | a new or changed instance has not built its first windows yet |
| Backfilling | building history; *Next window* is the first window not yet built |
| Held | held until the instances it reads catch up; the notes name them |
| Failed | a calculation failed; the notes give the windows and the error |
| Unmatched | an input matches no stream, or several |

*Progress* is how long ago this viewer saw the instance's next window move on,
or become current. The first refresh has nothing to compare with, so it shows
`—`. An instance that is replaced, or whose next window moves back (a
correction or a redefinition reopened earlier windows), starts again. The
viewer keeps this for as long as it runs and stores nothing; it shows no
percentages or time estimates.

Ctrl+C stops the viewer. The server's calculations carry on.

## Pause and recompute

| Command | Action |
|---|---|
| `acquirium transform pause NAME [--wait]` | Apply the pause to every scope. Add `--wait` to let work in progress finish. |
| `acquirium transform resume NAME` | Resume evaluation and let the calculation catch up. |
| `acquirium transform recompute NAME [--scope S] [--range START END]` | Preview and confirm selected windows. Use `--dry-run` for estimates alone. |
| `acquirium transform recompute-status ID [--wait]` | Follow the original request without submitting another. |

See [recomputation](../../how-to/check-deploy-transforms.md#recompute-history)
and [pausing](../../how-to/check-deploy-transforms.md#pause-a-transform).

## `acquirium reload`

```bash
acquirium reload [--dry-run] [--wait [--timeout SECONDS]] [--allow-replacement] [--verbose] [--json] [--config PATH] [--server-url HOST] [--server-port PORT]
```

Asks the server to read its configuration file again and install exactly the
`[[transforms]]` and `[[actors]]` it lists. Entries no longer listed are
removed. Check [installation outcomes](../transforms/deploying.md#installation-outcomes)
for partial changes and safe retries. A failed actor start exits 1 even
when every affected transform has caught up.

A reload refuses to let a configuration entry take over a transform or actor
name that another file installed. `--allow-replacement` accepts every
replacement that this reload lists, and only for this reload. Two entries
that declare the same name are refused even with the flag.
With `--dry-run` the server prints a deployment preview instead, calculating
and installing nothing: per transform, the work the change schedules
directly, with why, how many time ranges it would recalculate and retract
and at most how much work that is, then apart, what transforms downstream
may recalculate if their inputs change. `--verbose` adds each instance with
all of its ranges. The preview also lists every declaration conflict. With
`--json` the command prints the result document, and a refused reload prints
`{"ok": false, ...}` with the error, stage, failing declaration, conflicts
and what is installed now. See
[Previewing a change](../transforms/deploying.md#previewing-a-change).

Successful installation returns while builds proceed. `--wait` also waits for
direct and downstream builds through the deployment epoch. Unchanged reloads
have no new builds to await. `--timeout` applies to the catch-up phase only,
in seconds. Zero requests one observation. Late success is rejected, though
network I/O can delay return. A blocked or superseded wait or timeout exits 1.
Inspect `catch_up` with `--json`. A dry run cannot wait.

## `acquirium status`

```sh
acquirium status [--verbose] [--check] [--json] [--config PATH] [--server-url HOST] [--server-port PORT]
acquirium status --watch [--verbose] [-n SECONDS]
```

Each refresh makes one request. See [example output for all four modes](../../how-to/observe.md#read-status-output).
Text watch uses the same two-second delay and `--interval` as transform
watch. One-shot output can be JSON. A complete observation exits 0 even
when errors are present, or 1 with `--check` if errors are reported.
Invalid arguments exit 2. An unreachable server or unavailable required
observation exits 3. Preserve the output for partial results.

Add `--verbose` (`-v`) to compare client and server versions, check effective
resource settings and see memory use by process. The client version remains
available if the server is unreachable. For the local version alone, use
`acquirium --version`.

With `--verbose --json`, read `client` and `server` for runtime details,
`resources` for settings and `memory` for resident memory in bytes.
The DuckDB buffer limit covers only part of the server's memory.
See [memory and settings](../../how-to/observe.md#check-memory-and-settings).
Text and JSON can include sensitive error messages.

## `acquirium config init`

```bash
acquirium config init [PATH] [--force]
```

Writes a starter `acquirium.toml` with a local server and one example driver.

| argument or option | meaning |
|---|---|
| `PATH` | the file to write, or a folder to put `acquirium.toml` in. Default `acquirium.toml` |
| `--force`, `-f` | overwrite the file if it exists |

## `acquirium example init`

```bash
acquirium example init [PATH] [--step MINUTES] [--force]
```

Creates a folder with the files of the example plant, a seawater desalination plant.
It does not start a server.

- `model.ttl` is the plant model.
- `data.csv` is the data of the plant for the year 2025, with a `time` column and one column per stream.

| argument or option | meaning |
|---|---|
| `PATH` | the folder to create. Default `example` |
| `--step` `<int>` | minutes between two rows of `data.csv`. Default `60` |
| `--force`, `-f` | overwrite the two files if they exist |

```bash
acquirium example init
```
```text
Wrote example/model.ttl
Wrote example/data.csv (8760 rows, 32 streams)
```

The files are used in [5 - A Full Example](../../tutorials/a-full-example.md).

## `acquirium clear`

```bash
acquirium clear [PATH] [--all] [--yes] [--config PATH]
```

Erases the stored data of a data folder: the graph, the readings and everything else in it.
The embeddings of the text matcher are kept, because they take long to build and do not depend on your data.
It does not start a server.

| argument or option | meaning |
|---|---|
| `PATH` | the data folder to clear. Default: `server.data_dir` of the config, else `.acquirium` in the current folder |
| `--all` | also erase the embeddings, by removing the whole folder |
| `--yes`, `-y` | do not ask for confirmation |
| `--config`, `-c` `<path>` | an `acquirium.toml`; without it, `./acquirium.toml` is used if it exists |

The command exits with status 1 and erases nothing when:

- a server is using the folder. Stop it first.
- the folder does not look like an Acquirium data folder.
- the confirmation is declined.

```bash
acquirium clear
```
```text
Erase the stored data in /home/you/my-plant/.acquirium? [y/N]: y
Cleared /home/you/my-plant/.acquirium
```

The command leaves PostgreSQL databases and files outside the selected folder available. It reports when the configuration points to one of those locations.

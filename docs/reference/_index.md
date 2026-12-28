---
title: Reference
---

This section describes every public interface of Acquirium: each function, method and class with its signature, parameters, return value and errors.
The pages are grouped by what you are working with.

## Python

| section | what it covers |
|---|---|
| [Client](client/_index.md) | `aq.init()`, `aq.shutdown()` and the methods of the client: registering streams, inserting data, the graph, metadata, logs |
| [Query](query/_index.md) | the query builder returned by `acq.query()`, filters, columns, reading metadata and data |
| [Drivers](drivers/_index.md) | the driver base classes, the hooks you override, the helpers, configuration keys and the built-in drivers |
| [Transforms](transforms/_index.md) | the `Transform` and `CanonicalTransform` classes, their inputs and outputs, previewing and installing |
| [Actors](actors.md) | timer callbacks, input snapshots, graph changes and checkpointed state |
| [Experiments](experiments/_index.md) | studies, runs, variables, recording and reading results, model adapters |

## Server

| section | what it covers |
|---|---|
| [Operations](../how-to/observe.md) | inspect progress, failed processes and missing observations |
| [Command line](server/cli.md) | the `acquirium` command and every subcommand |
| [Server configuration](server/configuration.md) | every key of `acquirium.toml` |
| [HTTP API](server/http-api.md) | the HTTP endpoints of the server |
| [Storage upgrades and backups](server/storage-migrations.md) | check compatibility, back up a deployment and rehearse recovery |

## Terms

The [glossary](glossary.md) defines the terms used across the documentation.

## How to read an entry

Every entry has the same parts:

- the **signature**, with the default value of each parameter,
- **Parameters**, one line per parameter with its type,
- **Returns**, the type and the shape of the result,
- **Raises**, the errors you can expect and when,
- an **Example**, with its output.

Parameters after a `*` in a signature must be given by name.

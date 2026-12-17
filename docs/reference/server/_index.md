---
title: Server
---

The reference for running the Acquirium server: the command line, the config file, the HTTP API and how stored data is upgraded.

| page | what it covers |
|---|---|
| [Command line](cli.md) | the `acquirium` command and every subcommand, with their options |
| [Server configuration](configuration.md) | every key of `acquirium.toml` and the environment variables that override them |
| [HTTP API](http-api.md) | the HTTP endpoints the server exposes |
| [Storage migrations](storage-migrations.md) | how stored data is upgraded when a new version opens it |
| [Copy legacy readings](legacy-migration.md) | copy readings from an earlier release's server with `acquirium migrate`, and roll back |

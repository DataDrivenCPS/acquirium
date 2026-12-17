---
title: Server
---

The reference for running the Acquirium server covers the command line, the config file, the HTTP API, and backups.

| page | what it covers |
|---|---|
| [Command line](cli.md) | the `acquirium` command and every subcommand, with their options |
| [Server configuration](configuration.md) | every key of `acquirium.toml` and the environment variables that override them |
| [HTTP API](http-api.md) | the HTTP endpoints the server exposes |
| [Storage upgrades and backups](storage-migrations.md) | move to a new release's storage, or back up and restore a deployment |
| [Copy legacy readings](legacy-migration.md) | copy readings from an earlier release's server with `acquirium migrate`, and roll back |

---
title: Transform commands
---

| Command | Purpose |
| --- | --- |
| `acquirium transform list` | List installed transforms, their status, and their instances' statuses |
| `acquirium transform inspect NAME` | Show each instance's scope, bindings, the stage each input reads, and failures |
| `acquirium reload --dry-run` | Report what installing the configuration's `[[transforms]]` and `[[actors]]` would change |
| `acquirium reload` | Install exactly what the configuration lists, all or nothing |

The server reads its own configuration file on reload, so edit the file the
server was started with. A spec has the form `path/to/module.py:target`; see
[Installing transforms](deploying.md). The commands use the configured server
address, or `--server-url` and `--server-port`.

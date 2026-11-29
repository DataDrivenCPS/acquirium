---
title: Apps and engine status
---

| Method | Result |
| --- | --- |
| `deploy(*declarations)` | Deploy `aq.App` and `aq.Canonical` declarations together, in dependency order |
| `preview(*declarations)` | Report the groups, streams and work a deployment would involve, changing nothing |
| `remove(*declarations_or_names)` | Retract apps' current outputs; an app another reads is removed with it |
| `list_apps()` | List declarations and published operators |
| `inspect_app(name)` | Report selected streams, warnings and failures for one app |
| `engine_status()` | Report publication progress, capacity and failures |
| `engine_snapshot()` | Capture a published epoch and active plan |
| `retry_engine()` | Request another attempt for failed operators |
| `wait(receipt, timeout=30)` | Wait for an accepted write to publish |
| `changes(epoch=0, ordinal=0, limit=1000, timeout=30)` | Read a page of signed changes |

Inspection can report `pending` during plan activation. Use
[deploying apps](../apps/deploying.md) for details and [the change feed guide](../../how-to/consume-streaming-changes.md) for cursor handling.

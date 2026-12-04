---
title: Apps and engine status
---

| Method | Result |
| --- | --- |
| `reload(dry_run=False, wait=30)` | Install the configured transforms and actors. `wait` is the publication wait in seconds. `dry_run` reports the planned changes. |
| `preview(*instances)` | Report each instance, its bindings and the work installing it would involve, changing nothing |
| `list_transforms()` | List installed apps and their instances |
| `inspect_transform(name)` | Report one app's instances, bindings, warnings and failures |
| `engine_status()` | Report publication progress, capacity and failures |
| `engine_snapshot()` | Capture a published epoch and active plan |
| `retry_engine()` | Request another attempt for failed operators |
| `wait(receipt, timeout=30)` | Wait for an accepted write to publish |
| `changes(after=0, skip=0, limit=1000, timeout=30)` | Read a page of signed changes |

Inspection can report `pending` during plan activation. Apps are installed
only from the configuration; see [installing apps](../apps/deploying.md) for details and [the change feed guide](../../how-to/consume-streaming-changes.md) for cursor handling.

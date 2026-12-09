---
title: Transforms and engine status
---

| Method | Result |
| --- | --- |
| `reload(dry_run=False)` | Install the server configuration's `[[transforms]]`, all or nothing; `dry_run` reports the changes instead |
| `preview(*instances)` | Report each instance, its bindings and the work installing it would involve, changing nothing |
| `list_transforms()` | List installed transforms and their instances |
| `inspect_transform(name)` | Report one transform's instances, bindings, warnings and failures |
| `engine_status()` | Report publication progress, capacity and failures |
| `engine_snapshot()` | Capture a published epoch and active plan |
| `retry_engine()` | Request another attempt for failed operators |
| `wait(receipt, timeout=30)` | Wait for an accepted write to publish |
| `changes(after=0, skip=0, limit=1000, timeout=30)` | Read a page of signed changes |

Transforms are installed only from the configuration; see
[installing transforms](../transforms/deploying.md),
[transform status](../transforms/deploying.md#transform-status) for what inspection
reports, and [the change feed guide](../../how-to/consume-streaming-changes.md) for
cursor handling.

---
title: Upgrading a change-feed consumer
---

The layout 10 beta removes the signed change feed and its cursor.
A previous cursor cannot be resumed against a migrated store. Keep
the old service available for consumers that require it.

For a current view, read an explicit snapshot and wait for any required
builds. For rollback, record the original source operations and request
IDs before submission. See the [migration rehearsal](../reference/server/layout10-rehearsal.md).

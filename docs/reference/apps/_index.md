---
title: Apps
---

An app calculates new measurements from the ones a query finds. Declare one
with `aq.App`, or clean a measurement in place with `aq.Canonical`, and deploy
them with `client.deploy(...)`. Acquirium compiles the declarations into one
Escapement plan. As readings arrive or are corrected, Escapement publishes the
source readings and the affected results together. Set
`freshness="asynchronous"` to calculate in the
[background](deploying.md#background-refresh).

Start with [Build your first soft sensor](../../tutorials/advanced/first-app.md)
or use [Write a soft sensor](../../how-to/write-soft-sensors.md) for common app patterns.

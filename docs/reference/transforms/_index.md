---
title: Transforms
---

A transform calculates new measurements from the ones a query finds. Write a
subclass of `aq.Transform` to derive new measurements, or of `aq.CanonicalTransform` to clean
a measurement in place. Then build an instance that binds the class's inputs
to the plant model, and list that instance in the configuration's `[[transforms]]`
entries. The server installs the configured transforms when it starts, and again on
`acquirium reload`. Acquirium compiles them into one Escapement plan. As
readings arrive or are corrected, Escapement publishes the source readings and
the affected results together. Set `freshness = "asynchronous"` to calculate
in the [background](deploying.md#background-refresh).

Start with [Build your first soft sensor](../../tutorials/advanced/first-soft-sensor.md)
or use [Write a soft sensor](../../how-to/write-soft-sensors.md) for common transform patterns.

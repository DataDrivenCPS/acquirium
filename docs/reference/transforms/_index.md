---
title: Transforms
---

A transform calculates new measurements from the ones a query finds. Write a
subclass of `aq.Transform` to derive new measurements, or of `aq.CanonicalTransform` to present
a cleaned stage of a measurement while preserving the raw readings. Then build an instance that binds the class's inputs
to the plant model, and list that instance in the configuration's `[[transforms]]`
entries. The server installs the configured transforms when it starts, and again on
`acquirium reload`. Acquirium compiles them into one Escapement plan. Escapement publishes source readings first. It then evaluates affected windows
and publishes changed results. For a script that needs those results before
continuing, see [Wait for a write](../client/transforms.md#wait-for-a-write).

To inspect the proposed values before installing, use a class's
[offline simulation](transform-class.md#offline-simulation) or pass an
instance to [`client.simulate`](../client/transforms.md#simulate).
[Try a transform](../../how-to/simulate-transforms.md) walks through both.

Start with [Build your first soft sensor](../../tutorials/advanced/first-soft-sensor.md)
or use [Write a soft sensor](../../how-to/write-soft-sensors.md) for common transform patterns.

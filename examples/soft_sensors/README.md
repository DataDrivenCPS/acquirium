# Temperature summaries by tank

```sh
uv run --locked python -m examples.soft_sensors.run
```

Run from the repository root. The script starts a local server and computes a
ten-second mean for each tank, finds the hottest tank in the plant, and raises
an alarm above 27 °C. It then adds a late reading, corrects a value, moves a probe
between tanks, and deletes a reading.

Read [metadata.ttl](metadata.ttl) for the tank membership and
[declarations.py](declarations.py) for the transform classes and the queries that
bind them; [acquirium.toml](acquirium.toml) installs them. The mean has one
instance per tank and the hottest-tank transform one per plant, and each output is
attached there, so the next transform's query finds it
through the graph. Moving a probe
recalculates both tanks' history using its current membership.

The means weight observations equally. The alarm stores the hottest temperature
while it is above the limit; no row means clear. Each stage reads one published
snapshot. Pass `--data-dir /path/to/demo-data` to retain the history.

For a guided introduction, start with [the sine-wave driver and threshold](../transformation/README.md),
then [the turbidity alarm](../turbidity/README.md). The
[calculation guide](../../docs/how-to/write-soft-sensors.md) explains how
to write your own transform.

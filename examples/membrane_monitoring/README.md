# Stateful membrane monitoring

Run the complete example from the repository root:

```sh
uv run --locked python -m examples.membrane_monitoring.run
```

It starts a local Acquirium server, registers flux, transmembrane pressure and
permeate conductivity for two membrane skids, and installs three transforms whose
results build on the results before them, and a fourth that applies the
hourly fit to every reading:

```text
conductivity ──> smoothed conductivity     exponentially weighted mean
conductivity ──> conductivity drift        CUSUM statistic and alarm
flux, TMP ─────> membrane permeability     recursive least squares, hourly
flux, TMP ─────> flux residual             flux − permeability × TMP
  + permeability, the latest in two hours
```

Each of the first three transforms' `calculate` takes a fourth parameter,
`previous`. Escapement evaluates its windows in event-time order and passes
each call the latest earlier window that wrote outputs. Those outputs are the
calculation's state, so each one returns what it carries forward: the smoothed value,
the CUSUM statistic, and the permeability estimate with its variance. Nothing
else is kept between calls, so the results are the same however late the
readings arrive, and they survive restarts like any derived stream.

Read these files in order:

- [metadata.ttl](metadata.ttl): the skids and the class of each point.
- [declarations.py](declarations.py): the three sequential transform classes and
  the residual, registration, and the instances: one query per measurement
  class, one instance per skid, and the parameters: the smoothing time
  constant, each skid's drift target, allowance and limit, and the fit's
  forgetting factor.
- [acquirium.toml](acquirium.toml): the `[[transforms]]` entry that installs them.
- [run.py](run.py): simulated readings, a late spike, its deletion, and a late
  flux reading.

The simulated skid 1 fouls: its permeability falls from 3.0 by
0.05 L/m²/h/bar per hour, and its permeate conductivity rises by
8 µS/cm from 08:00. The fit follows the decline about four hours behind, as a
forgetting factor of 0.8 per hourly window implies. The drift alarm raises
about half an hour after the rise. Skid 2 holds steady.

The residual transform reads the permeability instance of the same skid
(`permeability.output("permeability")`) through a rolling window that looks back two hours and steps every
five minutes. Each five-minute reading takes the latest estimate at or before
it, and none once the estimate is more than two hours old, so a stalled fit
is not applied indefinitely. A residual is written at each time with both
flux and TMP. Each hour's estimate is stamped at the hour's start and fitted to
that hour's readings, so a residual compares a reading with an estimate
fitted partly to it. Skid 1's residual turns negative, since its estimate lags
the fouling, and skid 2's is about zero.

Each late reading repairs the results after it, in order, until they stop
changing:

- **The spike** raises skid 2's drift statistic, which falls back to zero
  within about two and a half hours. The repair stops at the first unchanged
  statistic. The smoothed conductivity changes at every later reading, since
  an exponentially weighted mean only fades the spike.
- **Deleting the spike** restores every earlier result.
- **The late flux reading** changes its hour's permeability and every later
  estimate. Each changed estimate repairs the residuals that read it, those
  until the next estimate, so every residual from 05:00 changes. The late
  reading has no TMP at its time, so it has no residual of its own.

Escapement sends a sequential transform's windows to the worker in runs, so a
repair costs little more than the calculation's own work per window it reaches,
a fraction of a millisecond here. A filter that forgets
slowly repairs to the end of its history: give it a coarser window, as the
permeability fit's hourly buckets do, or restart it each period by comparing
`previous.output_time` with the output time. See
[the transforms reference](../../docs/reference/transforms/transform-class.md) for the
classes, their instances, and the context `calculate` receives.

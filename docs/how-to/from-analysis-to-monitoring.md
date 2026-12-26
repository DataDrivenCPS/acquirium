---
title: Take a calculation from analysis to live monitoring
---

Start with a question you can check against recorded data. For example,
does a building's power meter still track its flow meter? Use a transform
to calculate a score for each hour. When you also need to act on the latest
score or refresh a fitted model on a timer, add an actor.

## Compare the same hours

From the root of an Acquirium checkout, run the building example.

```sh
cd examples/building_pca
uv run --locked python run.py
```

The example fits a principal component model on the preceding 30 days
and scores the held-out hour. It checks all 24 hourly timestamps and scores
for October 1 against both a local frame and stored readings. The reference
score rises from 0.022 at 11:00 UTC to 1.570 at 13:00 after the meters diverge.

Use [simulation](simulate-transforms.md) to compare a different number of
components. Keep the same inputs, training history and scoring hours. Before
changing the deployed definition, preview how many windows it will affect.

## Rehearse a correction and a restart

In the same directory on Linux, run the workshop with assertions enabled.

```sh
POLARS_MAX_THREADS=4 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 uv run --locked python workshop.py
```

The workshop corrects an input and checks the downstream result. It also
installs a deliberately failing calculation. Look for the failure in the
status output and the return to healthy scoring after repair. The last
check follows a pending write across a server restart. Keep the JSON report
with the output of `git rev-parse HEAD` so you can repeat the run.

For your own calculation, follow [the deployment guide](check-deploy-transforms.md).
For a shorter exercise, [the turbidity tutorial](../tutorials/turbidity.md)
compares the alarm before and after late readings using two snapshots.

## Watch a model change while readings arrive

From the repository root, start the separate membrane and alarm example.

```sh
cd examples/actors
uv run --locked acquirium server
```

In another terminal in `examples/actors`, inspect the processes and follow
the alarm log.

```sh
uv run --locked acquirium actor list
uv run --locked acquirium actor logs turbidity-alarm -f
```

The driver publishes 0.8 NTU readings that trigger the alarm. After 20
seconds it doubles the membrane permeability. The fitting actor periodically
publishes new coefficients. The prediction transform uses those coefficients
to calculate flux. A fit that spans the change can give an intermediate
prediction. See `examples/actors/README.md` for the query that checks it.

Stop the log follower and server with Ctrl-C in their respective terminals.
To build up a deployment one step at a time, follow
`examples/beta_walkthrough/README.md` in a fresh copy of that directory.
It starts with a tank level driver and adds cleaning, an alarm and a forecast.
See [actors](../reference/actors.md) for scheduling and
[server observation](observe.md) for checking a running deployment.

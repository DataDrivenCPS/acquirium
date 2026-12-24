# Measure inspection costs

Run each command with a fresh directory on the same machine. The recovery
benchmark records revision and dependency versions from the checkout.

```sh
uv run --locked python -m benchmarks.recovery /tmp/aq-wide --streams 30000 --inspect
uv run --locked python -m benchmarks.recovery /tmp/aq-active --streams 1000 --active
uv run --locked python -m benchmarks.observation_history /tmp/aq-history --rows 5001 --cycles 3
```

The first command separates server, encoding and client work. Compare
list and status payloads with one scope and all scopes. The second samples
idle, partially behind and broadly behind calculations. The last checks
every mean, including the partial final bucket, while measuring observer
requests alongside writes and historical recomputation. Report elapsed
times with workload sizes and machine details. They are descriptive,
not test thresholds.

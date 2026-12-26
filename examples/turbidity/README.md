# Turbidity alarm pipeline

Run from this directory:

```sh
uv run --locked python run.py
```

The [tutorial](../../docs/tutorials/turbidity.md) explains the two transforms and
shows the output before and after late readings arrive.

- [calculations.py](calculations.py) defines the cleaner and alarm classes, and an instance of each that binds it to the plant.
- [acquirium.toml](acquirium.toml) lists those instances, so the server installs both transforms.
- [samples.py](samples.py) supplies the same observations to the server and the tutorial plot.
- [run.py](run.py) starts a temporary server with that configuration, loads the plant and the sample data, and compares the alarm snapshots.

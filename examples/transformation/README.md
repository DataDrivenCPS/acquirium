# Sine-wave driver and threshold transform

From the repository root, start the server with the example configuration.

```sh
uv run --locked acquirium server --config examples/transformation/acquirium.toml
```

The [driver](publish.py) writes one reading per second. Add this entry to
[acquirium.toml](acquirium.toml) to run the [threshold transform](sine_threshold.py)
on that stream.

```toml
[[transforms]]
spec = "sine_threshold.py:high_wave"
```

In a second terminal, reload the configuration.

```sh
uv run --locked acquirium reload --config examples/transformation/acquirium.toml
```

Open `uv run --locked python` and query the output. It contains the readings
above 0.5.

```python
import acquirium as aq

plant = aq.Acquirium(server_url="127.0.0.1", server_port=8000)
print(plant.query().measurement(transform="high-wave", port="high").dataframe().tail(8))
```

Stop the server with Ctrl-C. It stores readings under `.data/`.

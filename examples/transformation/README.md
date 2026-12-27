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

In a second terminal, preview the new transform before installing it.

```sh
uv run --locked acquirium reload --config examples/transformation/acquirium.toml --dry-run
```

Look for `high-wave` in the report. Drop `--dry-run` to install it.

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

### Preview a threshold change

In `sine_threshold.py`, raise the cutoff from 0.5 to 0.8.

```diff
-        return {"high": value if value is not None and value > 0.5 else None}
+        return {"high": value if value is not None and value > 0.8 else None}
```

```sh
uv run --locked acquirium reload --config examples/transformation/acquirium.toml --dry-run --verbose
```

Look for `high-wave` under **Direct**. The preview leaves the 0.5 cutoff
in place. If you deploy the edit, a reading of 0.7 disappears from the
filtered output and stays in the raw stream.

Restore 0.5 in the file to leave the example as you found it.

Stop the server with Ctrl-C. It stores readings under `.data/`.

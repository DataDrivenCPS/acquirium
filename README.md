# Acquirium

Acquirium connects water treatment plant models with sensor data. Use Python
to find measurements by the equipment they belong to, pull readings into a
Polars DataFrame, and keep calculated measurements up to date as new data
arrives.

- **Find the signals you need.** Query a plant model for measurements such as the feed and permeate flows of a reverse-osmosis stage.
- **Build soft sensors.** Turn those flows into a recovery percentage, or use turbidity readings to detect a sustained alarm.
- **Record experiments.** Capture the streams and settings for a run so you can compare results later.

## Try it locally

From this checkout, run `uv sync --locked` with Python 3.11 or newer.
Save the following as `quickstart.py` and run it with
`uv run python quickstart.py`. It starts a local server, writes a tank
temperature reading, and prints the reading as a DataFrame.

```python
import acquirium as aq

plant = aq.init(data_dir=".acquirium", exact_only=True)
try:
    plant.register_streams([{
        "source_id": "demo",
        "stream_name": "tank-temperature",
        "point_uri": "urn:plant:tank-temperature",
        "unit": "http://qudt.org/vocab/unit/DEG_C",
        "value_kind": "numeric",
    }])
    plant.insert_timeseries(
        "demo", "tank-temperature",
        [("2026-10-31T12:00:00Z", 21.5)],
    )
    print(plant.query().measurement(uri="urn:plant:tank-temperature").dataframe())
finally:
    aq.shutdown()
```

## Work with your plant

- [Load a plant model](docs/tutorials/inserting-plant-model.md) and [query its measurements](docs/tutorials/querying-data.md).
- [Run the sine-wave threshold example](examples/transformation/README.md) to install a transform and query its output.
- [Record and compare experiment runs](docs/tutorials/advanced/experiments.md).
- [Run a shared server](docs/reference/server/configuration.md) and connect through the [HTTP API](docs/reference/server/http-api.md).

Acquirium uses [Escapement](https://github.com/gtfierro/escapement) to
store readings in a layout 11 directory and run calculations. The experiment
ledger supports DuckDB and PostgreSQL. For an older installation, follow the
[reading migration guide](docs/reference/server/legacy-migration.md) before
switching servers. See the [documentation index](docs/_index.md) for more guides.

## Run the tests

From the checkout, run `uv run pytest`. To include the optional PostgreSQL
and MQTT tests, set `ACQUIRIUM_TEST_PG_DSN` to a test database and start a
broker at `localhost:1883` or the address in `ACQUIRIUM_TEST_MQTT`.

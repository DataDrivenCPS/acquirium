"""Authoritative reads and canonical inputs through a real server restart."""
import json
from pathlib import Path

import polars as pl
import pytest

import acquirium as aq
from examples.turbidity import calculations
from examples.turbidity.run import LOCATIONS, SOURCE, TURBIDITY, readings, register

# Each test starts its own server with aq.init().
pytestmark = pytest.mark.usefixtures("separate_server")

CALIBRATE = '''import polars as pl

import acquirium as aq


class Calibrate(aq.CanonicalTransform):
    window = aq.Pointwise()

    def calculate(self, readings, context):
        return readings.select("time", pl.col("value") + 0.1)


# A second stage after the cleaner, selected by the cleaner's name.
calibrate = Calibrate(name="calibrate", measurement=aq.Query().measurement(transform="turbidity-clean"))
'''


def configure(directory, *specs):
    """List ``specs`` as the configuration's [[transforms]] and return its path."""
    config = directory / "acquirium.toml"
    entries = "".join(f"\n[[transforms]]\nspec = {json.dumps(str(spec))}\n" for spec in specs)
    config.write_text(f'[server]\ndata_dir = "server"\nexact_only = true\n{entries}')
    return config


@pytest.mark.integration
def test_replacement_discovery_physical_inputs_and_history_survive_restart(tmp_path):
    (tmp_path / "calibrate.py").write_text(CALIBRATE)
    turbidity_apps = f"{Path(calculations.__file__)}:apps"
    config = configure(tmp_path, turbidity_apps)
    client = aq.init(config, timeout=180)
    try:
        # Set up four turbidity streams; the configured cleaner and alarm start on them.
        register(client)
        receipt = client.insert_timeseries_batch(SOURCE, {
            location: readings(location, normal) for location, normal in LOCATIONS.items()
        })["receipts"][0]
        first_epoch = client.wait(receipt)["epoch"]
        raw = client.stream(SOURCE, "filter-3")
        original = raw.dataframe(view="raw", value_mode="coalesce")
        cleaned = raw.dataframe()
        assert cleaned.height == 25 and original.height == 48
        assert original["value"].to_list().count("Fault") == 1
        all_turbidity = client.query().measurement(alias="ntu", quantity_kind=TURBIDITY).data()
        assert len(all_turbidity.bindings) == 4
        assert all_turbidity.total_rows == 100
        # A calibration stage becomes the canonical view without adding a new measurement.
        configure(tmp_path, turbidity_apps, "calibrate.py:calibrate")
        assert client.reload()["transforms"]["added"] == ["calibrate"]
        expected = cleaned.with_columns(pl.col("value") + .1)
        assert raw.dataframe().equals(expected)
        # Adding a matching downstream stage did not rebind the cleaner.
        bound = {match["stream"] for item in client.inspect_transform("turbidity-clean")["transform"]["instances"]
                 for match in item["inputs"]["measurement"]["matches"]}
        assert bound == {str(client.stream(SOURCE, location)) for location in LOCATIONS}
        assert raw.dataframe(epoch=first_epoch).equals(cleaned)
        specific = client.query().measurement(alias="clean", transform="turbidity-clean").data()
        assert len(specific.bindings) == 4 and specific.total_rows == 100
        assert len(client.query().measurement(quantity_kind=TURBIDITY).data().bindings) == 4
        # Reopen the same store and check the latest, historical, and raw views.
        aq.shutdown()
        client = aq.init(config, timeout=180)
        raw = client.stream(SOURCE, "filter-3")
        assert raw.dataframe().equals(expected)
        assert raw.dataframe(epoch=first_epoch).equals(cleaned)
        assert raw.dataframe(view="raw", value_mode="coalesce").equals(original)
        # Removing the calibration stage makes the cleaner current again.
        configure(tmp_path, turbidity_apps)
        assert client.reload()["transforms"]["removed"] == ["calibrate"]
        assert raw.dataframe().equals(cleaned)
        configure(tmp_path)
        assert client.reload()["transforms"]["removed"] == ["turbidity-alarm", "turbidity-clean"]
        assert raw.dataframe(view="raw", value_mode="coalesce").equals(original)
    finally:
        aq.shutdown()

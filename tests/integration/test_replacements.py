"""Authoritative reads and canonical inputs through a real server restart."""
import json

import polars as pl
import pytest

import acquirium as aq

# Each test starts its own server with aq.init().
pytestmark = pytest.mark.usefixtures("separate_server")

SOURCE = "replacements"
LOCATIONS = ("filter-1", "filter-2")
TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"

CLEAN = f'''import acquirium as aq


class Clean(aq.CanonicalTransform):
    window = aq.Pointwise()

    def calculate(self, readings, context):
        return readings.select("time", "value").drop_nulls()


clean = Clean(name="turbidity-clean", measurement=aq.Query().measurement(quantity_kind="{TURBIDITY}"))
'''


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
    (tmp_path / "clean.py").write_text(CLEAN)
    config = configure(tmp_path, "clean.py:clean")
    client = aq.init(config, timeout=180)
    try:
        # Each measurement has one numeric reading and one analyser fault.
        client.register_streams([{
            "source_id": SOURCE, "stream_name": location,
            "property_uri": f"urn:replacements:{location}",
            "quantity_kind": TURBIDITY, "value_kind": "numeric",
        } for location in LOCATIONS])
        receipt, = client.insert_timeseries_batch(SOURCE, {
            location: [("2026-10-31T12:00:00Z", 0.5), ("2026-10-31T12:01:00Z", "Fault")]
            for location in LOCATIONS
        })["receipts"]
        first_epoch = client.wait(receipt)["epoch"]
        raw = client.stream(SOURCE, "filter-1")
        original = raw.dataframe(view="raw", value_mode="coalesce")
        cleaned = raw.dataframe()
        assert cleaned["value"].to_list() == [0.5]
        assert original["value"].to_list().count("Fault") == 1
        all_turbidity = client.query().measurement(alias="ntu", quantity_kind=TURBIDITY).data()
        assert len(all_turbidity.bindings) == all_turbidity.total_rows == len(LOCATIONS)
        # A calibration stage becomes the canonical view without adding a new measurement.
        configure(tmp_path, "clean.py:clean", "calibrate.py:calibrate")
        installed = client.reload()
        assert installed["transforms"]["added"] == ["calibrate"]
        assert installed.wait(timeout=30, interval=.05)["state"] == "caught_up"
        expected = cleaned.with_columns(pl.col("value") + .1)
        assert raw.dataframe().equals(expected)
        # Adding a matching downstream stage did not rebind the cleaner.
        bound = {match["stream"] for item in client.inspect_transform("turbidity-clean")["transform"]["instances"]
                 for match in item["inputs"]["measurement"]["matches"]}
        assert bound == {str(client.stream(SOURCE, location)) for location in LOCATIONS}
        assert raw.dataframe(epoch=first_epoch).equals(cleaned)
        specific = client.query().measurement(alias="clean", transform="turbidity-clean").data()
        assert len(specific.bindings) == specific.total_rows == len(LOCATIONS)
        assert len(client.query().measurement(quantity_kind=TURBIDITY).data().bindings) == len(LOCATIONS)
        # Reopen the same store and check the latest, historical, and raw views.
        aq.shutdown()
        client = aq.init(config, timeout=180)
        raw = client.stream(SOURCE, "filter-1")
        assert raw.dataframe().equals(expected)
        assert raw.dataframe(epoch=first_epoch).equals(cleaned)
        assert raw.dataframe(view="raw", value_mode="coalesce").equals(original)
        # Removing the calibration stage makes the cleaner current again.
        configure(tmp_path, "clean.py:clean")
        assert client.reload()["transforms"]["removed"] == ["calibrate"]
        assert raw.dataframe().equals(cleaned)
        configure(tmp_path)
        assert client.reload()["transforms"]["removed"] == ["turbidity-clean"]
        assert raw.dataframe(view="raw", value_mode="coalesce").equals(original)
    finally:
        aq.shutdown()

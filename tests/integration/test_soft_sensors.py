"""Semantic discovery and derived reads through a real local server.

Each test writes a configuration whose [[transforms]] install the soft-sensor
transforms, as a deployment would, and changes them with ``client.reload()``.
"""

import json
import os
from pathlib import Path
import time

import polars as pl
import pytest

import acquirium as aq
from acquirium.transforms import output_reference
from examples.soft_sensors.declarations import ALARM, HOTTEST, MEAN, SOURCE
from examples.soft_sensors.run import register

DIRECTORY = Path(__file__).resolve().parents[2] / "examples" / "soft_sensors"
PLANT = "urn:soft-sensors:plant"
TANK_A = "urn:soft-sensors:tank-a"
TANK_B = "urn:soft-sensors:tank-b"

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("separate_server")]
SECOND = 1_000_000_000
MEAN_A = output_reference(MEAN, TANK_A, "mean")
MEAN_B = output_reference(MEAN, TANK_B, "mean")
HIGHEST = output_reference(HOTTEST, PLANT, "hottest")
ALARM_STREAM = output_reference(ALARM, PLANT, "alarm")


def configure(directory, spec, *, server=""):
    """Write acquirium.toml with one [[transforms]] entry and return its path."""
    config = directory / "acquirium.toml"
    config.write_text(
        f'[server]\ndata_dir = "data"\nexact_only = true\n{server}\n'
        f'[[transforms]]\nspec = {json.dumps(str(spec))}\n'
    )
    return config


def instances(client, name):
    return [item for item in client.inspect_transform(name)["transform"]["instances"] if "id" in item]


def assert_outputs(client, expected, *, epoch=None):
    """Compare timestamped outputs at one epoch, with expected times in seconds."""
    if epoch is None:
        epoch = client.engine_snapshot()["epoch"]
    for reference, rows in expected.items():
        frame = client.client.timeseries_df(reference, epoch=epoch)
        assert frame["ts"].cast(pl.Int64).to_list() == [seconds * SECOND for seconds, _ in rows], reference
        assert frame["value"].to_list() == pytest.approx([value for _, value in rows]), reference
    return epoch


def test_semantic_python_chain_repairs_the_discovered_outputs(tmp_path):
    config = configure(tmp_path, DIRECTORY / "declarations.py:transforms")
    client = aq.init(config, timeout=180)
    try:
        # The configured tank means, plant maximum and alarm have no instances
        # until the three probes and the plant model are registered.
        assert client.inspect_transform(MEAN)["transform"]["instances"] == []
        register(client)
        assert [len(instances(client, name)) for name in (MEAN, HOTTEST, ALARM)] == [2, 1, 1]
        result = client.insert_timeseries_batch(SOURCE, {
            "a1": [(SECOND, 20), (11 * SECOND, 22)],
            "a2": [(2 * SECOND, 40), (12 * SECOND, 36)],
            "b1": [(3 * SECOND, 24), (13 * SECOND, 25)],
        })
        client.wait(result["receipts"][-1])
        initial = {
            MEAN_A: [(0, 30), (10, 29)],
            MEAN_B: [(0, 24), (10, 25)],
            HIGHEST: [(0, 30), (10, 29)],
            ALARM_STREAM: [(0, 30), (10, 29)],
        }
        first_epoch = assert_outputs(client, initial)

        # The calculated property is discoverable on tank A.
        query = client.query().entity(uri=TANK_A, alias="tank").measurement(transform=MEAN, alias="mean")
        discovered = query.data().metadata(include_stream_uris=True)
        assert discovered["stream_uri"].unique().to_list() == [MEAN_A]

        # A late negative timestamp belongs to the preceding bucket. Correcting two
        # later readings retracts the alarm and leaves the original epoch readable.
        result = client.insert_timeseries_batch(SOURCE, {
            "a1": [(-SECOND // 2, 18), (SECOND // 2, 26)],
            "a2": [(2 * SECOND, 20), (12 * SECOND, 20)],
        })
        client.wait(result["receipts"][-1])
        assert_outputs(client, {
            MEAN_A: [(-10, 18), (0, 22), (10, 21)],
            HIGHEST: [(-10, 18), (0, 24), (10, 25)],
            ALARM_STREAM: [],
        })
        assert_outputs(client, initial, epoch=first_epoch)

        # Deleting the only tank B sample in the first bucket removes its mean.
        client.wait(client.delete_timeseries(SOURCE, "b1", [3 * SECOND]))
        assert_outputs(client, {MEAN_B: [(10, 25)], HIGHEST: [(-10, 18), (0, 22), (10, 25)]})

        # Move probe a2 to tank B. Both tanks' historical means follow that change.
        client.sparql_update(
            f"DELETE DATA {{ <{TANK_A}> <http://data.ashrae.org/standard223#hasProperty> "
            "<urn:soft-sensors:probe-a2> }; "
            f"INSERT DATA {{ <{TANK_B}> <http://data.ashrae.org/standard223#hasProperty> "
            "<urn:soft-sensors:probe-a2> }",
            source_id="soft-sensor-layout",
        )
        assert_outputs(client, {
            MEAN_A: [(-10, 18), (0, 23), (10, 22)],
            MEAN_B: [(0, 20), (10, 22.5)],
            HIGHEST: [(-10, 18), (0, 23), (10, 22.5)],
            ALARM_STREAM: [],
        })
        # Lowering the alarm threshold, in a copy of the file, also evaluates
        # previously published windows.
        lowered = tmp_path / "lowered_declarations.py"
        lowered.write_text((DIRECTORY / "declarations.py").read_text().replace("THRESHOLD = 27.0", "THRESHOLD = 22.0"))
        configure(tmp_path, f"{lowered}:transforms")
        # The same names now come from another file: acknowledge the replacement.
        installed = client.reload(allow_replacement=True)
        assert installed["transforms"]["kept"] == sorted([ALARM, HOTTEST, MEAN])
        assert installed.wait(timeout=30, interval=.05)["state"] == "caught_up"
        assert_outputs(client, {ALARM_STREAM: [(0, 23), (10, 22.5)]})
    finally:
        aq.shutdown()


ROLLING = f'''
import acquirium as aq


class RollingMean(aq.Transform):
    collection_inputs = ("temperature",)
    outputs = {{"mean": aq.Output()}}
    window = aq.Rolling(lookback="10s", step="5s")

    def calculate(self, inputs, context):
        return {{"mean": inputs["temperature"]["value"].mean()}}


tanks = aq.Query().entity("urn:soft-sensors:Tank", alias="tank")
probes = tanks.measurement(alias="probe", data_source="{SOURCE}")
mean = RollingMean(name="{MEAN}", for_each=tanks, inputs={{"temperature": probes}})
'''


def test_rolling_app_repairs_overlapping_windows_through_restart(tmp_path):
    (tmp_path / "rolling_mean.py").write_text(ROLLING)
    config = configure(tmp_path, "rolling_mean.py:mean")
    client = aq.init(config, timeout=180)
    try:
        # Three readings fall on the grid. The 10 s window includes both endpoints.
        register(client)
        assert client.inspect_transform(MEAN)["transform"]["status"] == "active"
        result = client.insert_timeseries(SOURCE, "a1", [(0, 4), (5 * SECOND, 8), (10 * SECOND, 10)])
        client.wait(result["receipts"][-1])
        assert_outputs(client, {MEAN_A: [(0, 4), (5, 6), (10, 22 / 3), (15, 9), (20, 10)]})

        # Correcting 5 s repairs three windows. A late reading at -5 s stops contributing after 5 s.
        result = client.insert_timeseries(SOURCE, "a1", [(5 * SECOND, 14), (-5 * SECOND, 2)])
        client.wait(result["receipts"][-1])
        assert_outputs(client, {
            MEAN_A: [(-5, 2), (0, 3), (5, 20 / 3), (10, 28 / 3), (15, 12), (20, 10)],
        })

        # Deleting the last reading retracts 20 s while leaving the earlier windows intact.
        client.wait(client.delete_timeseries(SOURCE, "a1", [10 * SECOND]))
        remaining = [(-5, 2), (0, 3), (5, 20 / 3), (10, 9), (15, 14)]
        assert_outputs(client, {MEAN_A: remaining})
        plan = client.engine_snapshot()["plan"]
    finally:
        aq.shutdown()

    client = aq.init(config, timeout=180)
    try:
        assert client.engine_snapshot()["plan"] == plan
        assert_outputs(client, {MEAN_A: remaining})
        result = client.insert_timeseries(SOURCE, "a1", [(5 * SECOND, 8)])
        client.wait(result["receipts"][-1])
        assert_outputs(client, {MEAN_A: [(-5, 2), (0, 3), (5, 14 / 3), (10, 6), (15, 8)]})
    finally:
        aq.shutdown()


def test_native_warm_worker_failure_is_isolated_and_retryable(tmp_path, monkeypatch):
    # The worker imports this dependency once and can fail later without changing the transform source.
    environment = tmp_path / "environment"
    environment.mkdir()
    pid_log = tmp_path / "workers.jsonl"
    failure = tmp_path / "fail-worker"
    (environment / "soft_sensor_test_dependency.py").write_text(
        "import json, os\nfrom pathlib import Path\n"
        f"with open({str(pid_log)!r}, 'a') as handle:\n"
        "    handle.write(json.dumps([os.getpid(), os.getppid()]) + '\\n')\n"
        "def check():\n"
        f"    if Path({str(failure)!r}).exists():\n"
        "        raise RuntimeError('test dependency unavailable')\n"
    )
    # No distribution owns the dependency, which the server finds through
    # PYTHONPATH, so the transform captures its source; the worker imports that
    # copy, not one on its own path.
    monkeypatch.setenv("PYTHONPATH", str(environment))
    module = tmp_path / "soft_sensor_calculations.py"
    module.write_text(
        "import soft_sensor_test_dependency\n"
        + (DIRECTORY / "declarations.py").read_text().replace(
            "        return {\"mean\": inputs",
            "        soft_sensor_test_dependency.check()\n        return {\"mean\": inputs",
        )
    )
    config = configure(tmp_path, "soft_sensor_calculations.py:transforms", server="live_workers = 1\n")
    client = aq.init(config, timeout=180)
    try:
        register(client)
        result = client.insert_timeseries_batch(SOURCE, {
            "a1": [(SECOND, 20)], "a2": [(2 * SECOND, 40)], "b1": [(3 * SECOND, 24)],
        })
        client.wait(result["receipts"][-1])
        before = {MEAN_A: [(0, 30)], MEAN_B: [(0, 24)], HIGHEST: [(0, 30)], ALARM_STREAM: [(0, 30)]}
        epoch = assert_outputs(client, before)
        # The server imported it once to load the configuration; leave that out.
        imports = [json.loads(line) for line in pid_log.read_text().splitlines()]
        workers = [(pid, parent) for pid, parent in imports if parent != os.getpid()]
        assert len({pid for pid, _ in workers}) == 1
        assert all(pid != os.getpid() and pid != parent for pid, parent in workers)

        # A correction publishes while the warm calculation fails and leaves derived values stale.
        failure.touch()
        correction = [(2 * SECOND, 20)]
        receipt, = client.insert_timeseries(SOURCE, "a2", correction, request_id="blocked")["receipts"]
        assert receipt["accepted"] and receipt["published"]
        snapshot = client.wait(receipt)
        status = client.engine_status()
        assert status["accepted"] == status["applied"]
        assert status["published"] == snapshot["epoch"] > epoch
        assert status["pending"] == 0 and status["fault"] is None
        assert any("test dependency unavailable" in item.get("message", "") for item in snapshot["failures"].values())
        assert_outputs(client, before)
        assert client.stream(SOURCE, "a2").dataframe()["value"].to_list() == [20]
        assert client.inspect_transform(MEAN)["transform"]["status"] == "failed"
        alarm = client.inspect_transform(ALARM)["transform"]
        assert alarm["status"] == "held" and alarm["stale"]
        assert {row["reason"] for row in alarm["failures"].values()} == {"held"}

        again, = client.insert_timeseries(SOURCE, "a2", correction, request_id="blocked")["receipts"]
        assert again["sequence"] == receipt["sequence"]

        # Restoring the dependency repairs the pending windows without another reading.
        failure.unlink()
        client.retry_engine()
        deadline = time.monotonic() + 30
        while client.engine_snapshot()["failures"]:
            assert time.monotonic() < deadline, "soft sensor recovery timed out"
            time.sleep(0.05)
        assert_outputs(client, {
            MEAN_A: [(0, 20)], MEAN_B: [(0, 24)], HIGHEST: [(0, 24)], ALARM_STREAM: [],
        })
    finally:
        failure.unlink(missing_ok=True)
        aq.shutdown()

"""A real local server, native Python worker, and semantic DataObject client."""

from pathlib import Path
import re
import shutil
from textwrap import dedent
import time

import pytest

import acquirium as aq

# Each test starts its own server with aq.init().
pytestmark = pytest.mark.usefixtures("separate_server")


def test_config_installs_the_sine_driver_and_python_threshold(tmp_path):
    # Copy the example and speed up its config-loaded driver.
    example = Path(__file__).resolve().parents[2] / "examples/transformation"
    for name in ("acquirium.toml", "publish.py", "sine_threshold.py"):
        shutil.copyfile(example / name, tmp_path / name)

    # Record the request count from a direct batch write in the driver child.
    driver_module = tmp_path / "publish.py"
    driver_module.write_text(driver_module.read_text() + dedent("""\

        class ConfiguredSineWaveDriver(SineWaveDriver):
            def setup(self):
                from pathlib import Path

                super().setup()
                self.aq.register_streams([
                    {"source_id": "batch-probe", "stream_name": "sample", "value_kind": "numeric"},
                ])
                inserted = self.aq.insert_timeseries_batch(
                    "batch-probe", {"sample": [(0, 1.0), (1000, 2.0), (2000, 3.0)]},
                )
                Path(__file__).with_name("batch-count").write_text(str(len(inserted["receipts"])))
        """))

    config = tmp_path / "acquirium.toml"
    contents = (config.read_text()
                .replace("interval = 1.0", "interval = 0.05")
                .replace("publish.py:SineWaveDriver", "publish.py:ConfiguredSineWaveDriver")
                .replace("[[drivers]]", "[driver]\ninsert_batch_rows = 100\n\n[[drivers]]\ninsert_batch_rows = 2"))
    config.write_text(contents + '\n[[transforms]]\nspec = "sine_threshold.py:high_wave"\n')

    client = aq.init(config, timeout=60)
    try:
        # Each phase reports its start and duration while Uvicorn is waiting.
        server_log = (tmp_path / ".data" / ".runtime" / "server.log").read_text()
        startup = server_log.split("Waiting for application startup.", 1)[1]
        startup = startup.split("Application startup complete.", 1)[0]
        started = re.findall(r"^INFO: +\((\d+)/6\) (.+)\.\.\.$", startup, re.MULTILINE)
        finished = re.findall(r"^INFO: +\((\d+)/6\) (.+) \(done in \d+\.\d+s\)$", startup, re.MULTILINE)
        assert [number for number, _ in started] == ["1", "2", "3", "4", "5", "6"]
        assert finished == started
        assert "Reading the published plan" in startup
        assert "Verifying output metadata" in startup
        assert "Resolving bindings" in startup
        assert startup.index("Verifying output metadata") < startup.index("Checking the query graph")

        deadline = time.monotonic() + 30
        # Wait for a full cycle so the comparison exercises both sides of the threshold.
        while time.monotonic() < deadline:
            wave = client.query().measurement(alias="wave", uri="urn:example:sine-wave")
            high = client.query().measurement(transform="high-wave")
            if wave.dataframe().height >= 8 and high.dataframe().height >= 3:
                break
            time.sleep(0.1)
        else:
            pytest.fail("driver and Python threshold did not publish a full cycle")
        assert (tmp_path / "batch-count").read_text() == "2"
        driver, = client.drivers.values()
        assert driver.last_attempt and driver.last_success and driver.last_write
        sample = client.status()
        assert sample.exit_code(check=True) == 0, sample
        assert sample.drivers[0]["activity"]["last_write"] >= driver.last_write
        assert "spec" not in sample.drivers[0]
        assert driver.status().last_write >= driver.last_write

        instance, = client.inspect_transform("high-wave")["transform"]["instances"]
        output = client.stream(instance["outputs"]["high"])

        # The driver keeps publishing while the evaluator runs behind it, so
        # read the sources at the epoch the derived values reflect.
        snapshot = client.engine_snapshot()
        assert snapshot["evaluated"] <= snapshot["epoch"]
        readings = client.stream("sine-wave", "signal").dataframe(epoch=snapshot["evaluated"])
        raised = output.dataframe(epoch=snapshot["epoch"])
        assert dict(raised.iter_rows()) == {
            timestamp: value for timestamp, value in readings.iter_rows() if value > 0.5
        }
        crest = 2 ** -0.5
        assert readings["value"][:8].to_list() == pytest.approx(
            [0, crest, 1, crest, 0, -crest, -1, -crest]
        )
    finally:
        aq.shutdown()


def test_local_runtime_answers_kept_alive_requests_promptly(tmp_path):
    # Without TCP_NODELAY on the server's connections, each response on a
    # kept-alive connection waits about 40 ms for the client's delayed ACK.
    import http.client
    import statistics
    import time
    from urllib.parse import urlsplit

    client = aq.init(data_dir=tmp_path, exact_only=True, timeout=60)
    try:
        url = urlsplit(client.address)
        connection = http.client.HTTPConnection(url.hostname, url.port, timeout=10)
        times = []
        try:
            for _ in range(11):
                started = time.perf_counter()
                connection.request("GET", "/health")
                response = connection.getresponse()
                response.read()
                assert response.status == 200
                times.append(time.perf_counter() - started)
        finally:
            connection.close()
        assert statistics.median(times[1:]) < 0.02
    finally:
        aq.shutdown()

"""Measure building PCA trials in fresh Linux clients against a disposable server.

From the repository root run

    POLARS_MAX_THREADS=4 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 \
        python -m benchmarks.simulation

Each JSON line describes one trial. Time includes input normalization or
the HTTP request, calculation and result assembly. The working input frame
is already in memory for offline trials. VmHWM counts the whole client,
including imports, native buffers and the offline frame. Setup, insertion
and the deployed reference calculation run in separate processes.
"""

from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from time import perf_counter
from unittest.mock import patch
import weakref

import polars as pl

import acquirium as aq
from acquirium import simulation
from acquirium.internals.timestamps import time_ns
from examples.building_pca.declarations import PCAScore, SCORE, SOURCE, buildings
from examples.building_pca.readings import SENSORS, readings

HOUR = 3_600_000_000_000
DAY = 24 * HOUR
STEP = HOUR // 12
SITE = "urn:building-pca:hq"
START = time_ns("2025-10-01")
END = START + 31 * DAY
PERIODS = {
    "day": [(START, START + DAY)],
    "month": [(START, END)],
    "two_weeks": [(START, START + 7 * DAY), (START + 14 * DAY, START + 21 * DAY)],
    # As many scores as October, but ten times as much distinct training
    # data. Each pair of successive days still shares ten days of history.
    "spread": [(START - i * 20 * DAY, START - i * 20 * DAY + DAY) for i in range(30, -1, -1)],
}
BINDINGS = dict(
    name=SCORE, for_each=buildings,
    inputs={"sensors": buildings.measurement(alias="sensor", data_source=SOURCE)},
    parameters={"components": 2}, active_from=START, active_until=END,
)
# This file is also the temporary server's configuration target. The
# reference worker runs the original example class without instrumentation.
baseline = PCAScore(**BINDINGS)


def memory(key):
    """Read client-only RSS in MiB, including Polars and NumPy allocations."""
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith(key + ":"):
            return round(int(line.split()[1]) / 1024, 1)
    raise RuntimeError(f"missing {key} in /proc/self/status")


def measure(period, mode, source):
    """Count physical Arrow rows separately from samples used by each window."""
    sections = []
    windows = logical = indexed = 0
    read = simulation._section
    live = weakref.WeakKeyDictionary()

    class Page(simulation._Page):
        """Track the peak number of input rows in reachable page indexes."""

        def __init__(self, rows):
            nonlocal indexed
            super().__init__(rows)
            live[self] = rows.height
            indexed = max(indexed, sum(live.values()))

    def count(reader):
        sizes = []
        sections.append(sizes)
        for batch in read(reader):
            sizes.append(batch.height)
            yield batch

    class Measured(PCAScore):
        def calculate(self, inputs, context):
            nonlocal windows, logical
            windows += 1
            logical += inputs["sensors"].height
            return super().calculate(inputs, context)

    ranges = PERIODS[period]
    offline = mode == "offline"
    compare = mode == "compare"
    if offline:
        frame = pl.read_ipc(source, memory_map=False)
        supplied = frame.height * len(SENSORS)
    else:
        client = aq.init(address=source)
        # The spread trial also visits days before the reference month.
        candidate = Measured(**(BINDINGS | {"active_from": ranges[0][0]}))
        supplied = 0

    initial = memory("VmRSS")
    with patch.object(simulation, "_section", count), patch.object(simulation, "_Page", Page):
        start = perf_counter()
        if offline:
            results = Measured.simulate(inputs={"sensors": frame}, scope=SITE,
                                        parameters=baseline.parameters, ranges=ranges)
        else:
            results = client.simulate(candidate, scope=SITE, ranges=ranges, compare=compare)
        seconds = perf_counter() - start
        peak = memory("VmHWM")

    scores = results["score"]
    if compare:
        assert scores["status"].unique().to_list() == ["unchanged"]
    assert scores.height == windows == sum((end - start) // HOUR for start, end in ranges)
    per_window = (30 * DAY // STEP + 1) * len(SENSORS)
    assert logical == windows * per_window
    if not offline:
        assert indexed <= per_window + 2 * max(sections[0])
    values = scores["simulated" if compare else "value"]
    digest = sha256(scores["time"].to_physical().to_numpy().tobytes() + values.to_numpy().tobytes())
    print(json.dumps(dict(period=period, mode=mode, seconds=round(seconds, 3),
                          initial_mib=initial, peak_mib=peak, supplied=supplied,
                          transferred=sum(sections[0]) if sections else 0,
                          pages=len(sections[0]) if sections else 0, indexed=indexed,
                          stored=sum(sections[1]) if compare else 0,
                          windows=windows, logical=logical, outputs=scores.height,
                          digest=digest.hexdigest())))


def load(client, wide):
    """Wait for these source rows before starting the next experiment."""
    table = wide.unpivot(index="time", variable_name="stream_name").select(
        pl.col("time").cast(pl.Datetime("ns", "UTC")).alias("ts"), "stream_name", "value",
    )
    receipts = client.insert_timeseries_arrow(SOURCE, table.to_arrow(), timeout=180)["receipts"]
    client.wait(receipts[-1], built=True, timeout=300)
    return table.height


def benchmark(root):
    """Grow the same archive without changing any of October's input history."""
    config = root / "acquirium.toml"
    config.write_text('[server]\nexact_only = true\n')
    client = aq.init(config, data_dir=root / "state")
    client.register_streams([
        dict(source_id=SOURCE, stream_name=name, property_uri=f"urn:building-pca:{name}",
             value_kind="numeric", data_source=SOURCE) for name in SENSORS
    ])
    client.insert_graph_file("examples/building_pca/metadata.ttl", source_id="building-pca-layout")
    times, signals = readings(step=STEP)
    archive = pl.DataFrame({"time": times, **signals})
    relevant = pl.col("time").is_between(START - 30 * DAY, END, closed="left")
    short = archive.filter(relevant)
    rows = load(client, short)
    with config.open("a") as file:
        file.write(f'\n[[transforms]]\nspec = "{Path(__file__).resolve()}:baseline"\n')
    assert client.reload().wait(timeout=300, interval=.1)["state"] == "caught_up"
    digests = {}

    def run(period, mode):
        """Every trial gets a new client. All paths must agree bit for bit."""
        # In each scenario training spans overlap, so the union of the
        # reads is contiguous even where a range omits weeks of scores.
        start = PERIODS[period][0][0] - 30 * DAY
        end = PERIODS[period][-1][1] - HOUR
        expected = ((end - start) // STEP + 1) * len(SENSORS)
        source = client.address
        if mode == "offline":
            source = root / "training.arrow"
            archive.filter(pl.col("time").is_between(start, end)).rename(
                {key: str(aq.Stream.from_source(SOURCE, key)) for key in SENSORS}
            ).write_ipc(source)
        result = json.loads(subprocess.check_output([
            sys.executable, "-m", "benchmarks.simulation", period, mode, str(source),
        ]))
        print(json.dumps({"archive": rows, **result}), flush=True)
        assert digests.setdefault(period, result["digest"]) == result["digest"]
        assert result["transferred"] + result["supplied"] == expected
        assert result["stored"] == (result["outputs"] if mode == "compare" else 0)

    run("day", "server")
    rows += load(client, archive.filter(~relevant))
    for period in PERIODS:
        run(period, "offline")
        run(period, "server")
        if period != "spread":  # Only October has a complete deployed reference.
            run(period, "compare")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        measure(*sys.argv[1:])
    else:
        with tempfile.TemporaryDirectory(prefix="acquirium-pca-") as directory:
            try:
                benchmark(Path(directory))
            finally:
                aq.shutdown()

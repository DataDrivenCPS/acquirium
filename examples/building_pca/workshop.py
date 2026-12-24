"""Exercise the building workflow in a disposable managed server on Linux.

Run from examples/building_pca in the locked environment. Only private copies
of the declarations and configuration are edited. Every assertion is part
of acceptance, so run with Python assertions enabled.
"""

from contextlib import chdir
from importlib.metadata import version as package_version
import json
import platform
from pathlib import Path
import resource
import shutil
import tempfile
from time import monotonic, sleep
from unittest.mock import patch

import polars as pl
from polars.testing import assert_frame_equal

import acquirium as aq
from acquirium import simulation
from acquirium.internals.timestamps import time_ns
from acquirium.transforms import output_reference
from declarations import ACTIVE_FROM, PCAScore, SCORE, SOURCE, score
from readings import FAULT, SENSORS, readings
from run import DAY, HQ, PERIOD, load, training_frame

HOUR = DAY // 24
START = time_ns(ACTIVE_FROM)
CONFIG = """[server]
data_dir = "data"
exact_only = true
live_workers = 1
build_workers = 1

[[drivers]]
spec = "workshop_driver.py:Pair"
source_id = "pair"
interval = 0.2
"""


def until(check):
    """Poll an observable publication or driver condition, with a failure deadline."""
    deadline = monotonic() + 60
    while monotonic() < deadline:
        if check():
            return
        sleep(0.1)
    raise TimeoutError(f"condition at line {check.__code__.co_firstlineno} did not become true")


def run(root):
    """Run the analyst workflow and return measured seconds, rows and peak RSS."""
    started = monotonic()
    stats = {"python": platform.python_version(), "versions": {
        name: package_version(name) for name in ("acquirium", "escapement-db", "polars", "pyarrow", "numpy")
    }}
    config = root / "acquirium.toml"
    model = root / "declarations.py"
    example = Path(__file__).resolve().parent
    for filename in ("workshop_driver.py", "workshop_checks.py", "metadata.ttl"):
        shutil.copy(example / filename, root)
    source = (example / "declarations.py").read_text().replace(
        'return {"score": float(', 'return {"score": scaled(')
    source += "\n\ndef scaled(x):\n    return float(x)\n\ndef unrelated():\n    return 0\n"
    model.write_text(source)

    def configure(*specs):
        """Write the complete desired transform set to scratch storage."""
        config.write_text(CONFIG + "".join(f'\n[[transforms]]\nspec = "{s}"\n' for s in specs))

    configure()
    client = aq.init(config, timeout=180)
    times, series = readings()
    load_start = monotonic()
    load(client, times, series)
    stats["load_s"] = monotonic() - load_start
    client.register_streams([dict(source_id="observer", stream_name="marker", value_kind="numeric")])
    stats["archive_rows"] = len(times) * len(SENSORS)
    frame = training_frame(times, series)
    develop = monotonic()
    local = PCAScore.simulate(inputs={"sensors": frame}, parameters={"components": 2},
                              ranges=PERIOD, scope=HQ)["score"]
    stats["offline_s"] = monotonic() - develop
    assert client.scopes(score, ready_only=True) == [HQ]
    read = simulation._section
    pages = []

    def count(reader):
        """Count physical Arrow rows before distributing them to windows."""
        for page in read(reader):
            pages.append(page.height)
            yield page

    trial_start = monotonic()
    with patch.object(simulation, "_section", count):
        trial = client.simulate(score, scope=HQ, ranges=PERIOD)["score"]
    stats.update(trial_s=monotonic() - trial_start, input_rows=sum(pages), windows=trial.height)
    assert sum(pages) == 4 * ((30 * 24 + 23) * 4 + 1), pages  # 30 days plus 23 hours, both endpoints
    assert trial.height == 24
    assert_frame_equal(local, trial, check_exact=True)
    print(trial.select("time", "value").slice(11, 3))
    main, downstream, bad = "declarations.py:score", "workshop_checks.py:reader", "workshop_checks.py:broken"
    configure(main, downstream)

    def preview():
        """Preview precisely the files the next reload will install."""
        items = client.reload(dry_run=True)["transforms"]["transforms"]
        return next(item for item in items if item["name"] == SCORE)["instances"][0]["work"]

    def state(name=SCORE):
        """Read the installed declaration and its current progress."""
        return client.inspect_transform(name)["transform"]

    def output(name=SCORE, port="score"):
        """Read one port at the workshop building."""
        return client.stream(uri=output_reference(name, HQ, port)).dataframe()

    def settled():
        """Wait for all admitted work, including any build still able to run."""
        client.wait({"sequence": client.engine_status()["accepted"]}, built=True, timeout=90)

    def correct(value):
        """Replace exactly the noon meter sample, timing the acknowledged write."""
        at = monotonic()
        result = client.insert_timeseries_batch(SOURCE, {"power": [(FAULT, value)]}, wait=0)
        stats.setdefault("write_s", []).append(monotonic() - at)
        client.wait(result["receipts"][-1], built=True)

    work = preview()
    assert work["windows"] == 24
    stats["preview_rows"] = work["input_rows"]
    # Installation publishes the plan. Observe its own builds while a
    # later, unrelated write enters the same server.
    deploy = monotonic()
    deployment = client.reload()
    assert deployment.installed, deployment.receipt
    stats["first_status"] = deployment.transforms[SCORE].status()["status"]
    stats["install_s"] = monotonic() - deploy
    samples = []
    while deployment.status()["state"] in ("evaluating", "building"):
        progress = client.engine_status()["evaluating"]
        if progress and progress["kind"] == "build":
            samples.append(progress["windows_done"])
            if len(samples) == 1:
                at = monotonic()
                marker = client.insert_timeseries_batch("observer", {"marker": [(START, 1.0)]}, wait=0)
                stats["background_write_s"] = monotonic() - at
        assert monotonic() - deploy < 90
        sleep(0.05)
    stats["build_samples"] = samples
    assert deployment.wait(timeout=90)["state"] == "caught_up"
    stats["first_deployed_s"] = monotonic() - deploy
    assert state()["status"] == "active"
    if samples:
        client.wait(marker["receipts"][-1])
        assert client.stream("observer", "marker").dataframe()["value"].to_list() == [1.0]
    original = output()
    assert_frame_equal(trial.select("time", "value"), original, check_exact=True)
    correct(1000.0)
    changed = output()
    assert changed[:12].equals(original[:12]) and not changed[12:].equals(original[12:])
    assert_frame_equal(output("twice", "double"), changed.with_columns(pl.col("value") * 2), check_exact=True)

    version = state()["instances"][0]["version"]
    source = source.replace("return 0\n", "return 1\n")
    model.write_text(source)
    unchanged = preview()
    assert unchanged["change"] == "unchanged" and unchanged["windows"] == 0
    client.reload()
    assert state()["instances"][0]["version"] == version
    model.write_text(source.replace("return float(x)", "return 2 * float(x)"))
    work = preview()
    assert work["change"] == "redefined" and work["windows"] == 24
    assert client.reload().wait(timeout=90)["state"] == "caught_up"
    assert state()["instances"][0]["version"] != version
    assert_frame_equal(output(), changed.with_columns(pl.col("value") * 2), check_exact=True)
    compared = client.simulate(score, scope=HQ, ranges=PERIOD, compare=True)["score"]
    assert compared["stored"].equals(compared["simulated"] * 2)

    ranges = [(START, START + 2 * HOUR), (FAULT, FAULT + 3 * HOUR)]
    expect = client.preview_recompute(SCORE, ranges=ranges)["expect"]
    request = client.recompute(SCORE, ranges=ranges, expect=expect)
    done = request.wait(timeout=60)["instances"]
    assert done[0]["windows"]["evaluated"] == 5
    client.pause(SCORE, wait=True)
    frozen = output()
    correct(500.0)
    assert output().equals(frozen) and state("twice")["paused_upstream"] == [SCORE]
    client.resume(SCORE)
    settled()
    assert not output().equals(frozen)
    configure(main, downstream, bad)
    assert client.reload().wait(timeout=90)["state"] == "blocked"
    failure = state("broken")["error"]
    assert "intentional workshop failure" in failure
    print("Expected failure:", next(line for line in failure.splitlines() if "intentional workshop failure" in line))
    assert client.status().exit_code(check=True) == 1
    before = output()
    correct(250.0)
    assert not output().equals(before) and state("broken")["status"] == "failed"
    assert request.status()["instances"] == done
    saved = output()
    configure()
    assert SCORE in client.reload()["transforms"]["removed"]
    assert output().is_empty()
    assert client.stream(SOURCE, "power").dataframe().height == len(times)
    configure(main, downstream)
    assert SCORE in client.reload()["transforms"]["added"]
    settled()
    assert_frame_equal(saved, output(), check_exact=True)
    assert client.status().exit_code(check=True) == 0
    print("Healthy scores restored after removing the failed calculation.")

    def channel(name):
        """Read a driver channel through its stable source and name."""
        return client.stream("pair", name).dataframe()

    until(lambda: channel("left").height >= 2)
    last = channel("left")["time"].max()
    target = dict(source_id="pair", stream_name="left")
    record = client.delete_stream(**target)
    n = channel("right").height
    until(lambda: channel("right").height >= n + 3)
    assert channel("left").is_empty()
    client.undelete_stream(**target, deletion=record["request_id"])
    until(lambda: channel("left").height > 0)
    assert channel("left")["time"].min() > last
    client.pause(SCORE, wait=True)
    pending = client.recompute(SCORE, ranges=ranges)
    correct(125.0)
    stats["server_peak_mib"] = client.engine_status()["process"]["peak_rss_bytes"] / 2**20
    aq.shutdown()
    client = aq.init(config, timeout=180)
    assert state()["status"] == "paused" and output().equals(saved)
    client.resume(SCORE)
    assert client.recomputation(pending.request_id).wait(timeout=60)["instances"][0]["windows"]["evaluated"] == 5
    settled()
    assert not output().equals(saved)
    assert_frame_equal(output("twice", "double"), output().with_columns(pl.col("value") * 2), check_exact=True)
    assert client.recomputation(request.request_id).status()["instances"] == done
    stats["server_peak_mib"] = max(stats["server_peak_mib"],
                                   client.engine_status()["process"]["peak_rss_bytes"] / 2**20)
    stats["client_peak_mib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    stats["total_s"] = monotonic() - started
    return stats


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="building-workshop-") as directory:
        # Start the server outside the source directory so imports resolve
        # to the scratch copies even after a reload or restart.
        with chdir(directory):
            try:
                print(json.dumps(run(Path(directory)), indent=2))
            finally:
                aq.shutdown()

"""Trials against a live graph, a pinned reading snapshot and deployed workers."""

from pathlib import Path
import weakref

import numpy as np
import polars as pl
from polars.testing import assert_frame_equal
import pytest
from requests import HTTPError

import acquirium as aq
from acquirium.internals.timestamps import time_ns
from acquirium.transforms import output_reference
from examples.building_pca.declarations import PCAScore, SOURCE, buildings
from tests.epoch_helpers import epoch_server
from tests.plant import Plant, S223, TURBIDITY, NTU, install

HOUR = 3_600_000_000_000
DAY = 24 * HOUR
HQ = "urn:building-pca:hq"


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    # Small enough to put the start and end of one training window several
    # pages apart without making the test depend on production defaults.
    with epoch_server(tmp_path_factory.mktemp("simulation") / "data", read_batch_size=512) as opened:
        yield opened


@pytest.fixture
def system(server):
    manager, _, client = server
    try:
        yield manager, client
    finally:
        manager.apply_transforms([])


def test_pca_disjoint_weeks_read_overlap_once_and_match_deployment(system, monkeypatch):
    manager, client = system
    sensors = ("supply-temp", "return-temp", "flow", "power")
    client.register_streams([
        {"source_id": SOURCE, "stream_name": name, "property_uri": f"urn:building-pca:{name}",
         "value_kind": "numeric", "data_source": SOURCE}
        for name in sensors
    ])
    client.insert_graph_file(Path("examples/building_pca/metadata.ttl"), source_id="test-pca")
    start = time_ns("2025-03-01")
    periods = [(start, start + 7 * DAY), (start + 14 * DAY, start + 21 * DAY)]
    times = list(range(start - 32 * DAY, start + 22 * DAY, HOUR))
    rng = np.random.default_rng(7)
    streams, frames = {}, {}
    for i, sensor in enumerate(sensors):
        # The same unsorted, corrected observations go to ingest and the notebook.
        rows = [(t, float(rng.normal())) for t in times if i != 1 or t % DAY != HOUR]
        if i == 0:
            rows.append((start - 30 * DAY, 42.0))
        streams[sensor] = rows
        frame = pl.DataFrame(rows, orient="row", schema=["time", "value"])
        frames[str(aq.Stream.from_source(SOURCE, sensor))] = frame if i % 2 else frame.to_pandas()
    manager.core.wait(manager.insert_timeseries_batch(SOURCE, streams).receipt)
    # A scope override admits both weeks. A start between grid points
    # excludes the preceding score without shortening the training set.
    score = PCAScore(
        name="trial-pca", for_each=buildings,
        inputs={"sensors": buildings.measurement(alias="sensor", data_source=SOURCE)},
        parameters={"components": 1}, scope_parameters={HQ: {"components": 2}},
        active_from=start + DAY, active_until=start + 21 * DAY,
        scope_active={HQ: {"active_from": start - 1}},
    )
    local = PCAScore.simulate(inputs={"sensors": frames}, scope=HQ, parameters={"components": 2},
                              ranges=periods)["score"]

    # The very first training set includes a correction exactly on its
    # left edge. Reproduce its score from long and sparse wide frames too.
    long = pl.concat([pl.DataFrame(rows, orient="row", schema=["time", "value"])
                      .with_columns(pl.lit(str(aq.Stream.from_source(SOURCE, name))).alias("stream"))
                      for name, rows in streams.items()])
    wide = long.pivot(on="stream", index="time", values="value", aggregate_function="last")
    for data in (long, wide.to_pandas()):
        first = PCAScore.simulate(inputs={"sensors": data}, scope=HQ, parameters={"components": 2},
                                  ranges=[(start, start + 1)])["score"]
        assert_frame_equal(first, local.head(1), check_exact=True)

    received = []
    live = weakref.WeakSet()
    live_rows = []

    # Count the actual Arrow batches, not estimates or logical window rows.
    from acquirium import simulation as trials
    read = trials._inputs

    class Page(trials._Page):
        """Count indexed input rows still reachable as pages arrive."""

        def __init__(self, rows):
            super().__init__(rows)
            self.count = rows.height
            live.add(self)
            live_rows.append(sum(page.count for page in live))

    def count(reader, bindings):
        """Retain keys only for this small transfer audit."""
        for page in read(reader, bindings):
            received.append(page.select("stream", pl.col("time").to_physical()))
            yield page

    with monkeypatch.context() as patch:
        patch.setattr(trials, "_Page", Page)
        patch.setattr(trials, "_inputs", count)
        trial = client.simulate(score, ranges=periods)["score"]
    transferred = pl.concat(received)
    expected_keys = {(str(aq.Stream.from_source(SOURCE, name)), t) for name, rows in streams.items()
                     for t, _ in rows if start - 30 * DAY <= t < start + 21 * DAY}
    assert len(received) > 3 and max(map(len, received)) <= 512
    # At most the 30-day working set, the partial page at the left
    # and one page read ahead. The full trial spans 51 days.
    assert max(live_rows) <= 4 * (30 * 24 + 1) + 2 * 512 < len(expected_keys)
    assert not live
    assert set(transferred.iter_rows()) == expected_keys
    assert transferred.height == len(expected_keys)
    assert_frame_equal(trial, local, check_exact=True)

    # The first and last score of each week must see the same inputs when
    # evaluated alone, including the sample on the look-back boundary.
    separate = pl.concat([client.simulate(score, start=pair[0], end=pair[1])["score"] for pair in periods])
    assert_frame_equal(trial, separate, check_exact=True)
    assert trial.height == 2 * 7 * 24
    assert trial["time"].to_physical().to_list() == [t for a, b in periods for t in range(a, b, HOUR)]

    install(manager, score)
    ref = output_reference(score.name, HQ, "score")
    deployed = client.stream(uri=ref).dataframe()
    assert deployed.height == 21 * 24
    selected = deployed.filter(pl.col("time").to_physical().is_in(trial["time"].to_physical().to_list()))
    assert_frame_equal(trial.select("time", "value"), selected, check_exact=True)


def test_notebook_binding_readiness_for_waiting_and_ambiguous_inputs(system, monkeypatch):
    manager, client = system
    plant = Plant(manager, client, "scopes", second=False)
    tank1, tank2 = [f"{plant.ns}tank{i}" for i in (1, 2)]
    scopes = plant.tanks()

    class Notebook(aq.Transform):
        inputs = ("probe",)
        outputs = {"mean": aq.Output()}
        window = aq.FixedBucket("1h")

        def calculate(self, inputs, context):
            return {"mean": inputs["probe"]["value"].mean()}

    single = Notebook(name="single", for_each=scopes, inputs={"probe": plant.turbidity()})
    assert client.scopes(single) == [tank1, tank2]
    assert client.scopes(single, ready_only=True) == [tank1]
    assert client.simulate(single, scope=tank1)["mean"]["value"].item() == 2.0

    # The wire request accepts Section D's ISO bounds and only graph
    # fields. One second selects the whole first hour, including both rows.
    from acquirium.simulation import proposal_for

    fields = proposal_for(client.client, single).to_dict()
    assert "function" not in fields
    with client.client._simulation(fields, tank1, [("1970-01-01", "1970-01-01T00:00:01Z")], None) as reader:
        assert sum(batch.num_rows for batch in reader) == 2
    with pytest.raises(HTTPError, match="transform fields"):
        with client.client._simulation({**fields, "function": {}}, tank1, None, None):
            pytest.fail("simulation accepted executable fields")

    # Race a metadata edit against resolution. Refuse to send readings
    # for a binding that may have changed since its snapshot was pinned.
    resolve = manager.transforms._trial_plan

    def edit_after_resolution(proposal, installed):
        plan = resolve(proposal, installed)
        manager.insert_graph("<urn:edit> a <urn:revision> .", source_id="racing-edit")
        return plan

    with monkeypatch.context() as patch:
        patch.setattr(manager.transforms, "_trial_plan", edit_after_resolution)
        with pytest.raises(HTTPError, match="metadata changed.*retry") as exc:
            client.simulate(single, scope=tank1)
        assert exc.value.response.status_code == 409

    # An installation starts unambiguous. A graph edit adds a second
    # match for its first scope. Its second still waits for a sensor.
    from tests.fixtures.transforms.trial_calculations import Stats
    deployed = Stats(name="deployed", for_each=scopes, inputs={"probe": plant.turbidity()})
    install(manager, deployed)
    assert client.scopes("deployed", ready_only=True) == [tank1]
    client.insert_graph(f"<{tank1}> <{S223}hasProperty> <{plant.ns}extra> .", source_id="extra-model")
    client.register_streams([dict(source_id=plant.source, stream_name="extra",
                                  property_uri=f"{plant.ns}extra", unit=NTU, quantity_kind=TURBIDITY)])
    for target in (single, "deployed"):
        assert client.scopes(target) == [tank1, tank2]
        assert client.scopes(target, ready_only=True) == []
    with pytest.raises(HTTPError, match="ambiguous"):
        client.simulate(single, scope=tank1)
    with pytest.raises(HTTPError, match="waiting"):
        client.simulate(single, scope=tank2)
    with pytest.raises(HTTPError, match="unknown installed transform"):
        client.scopes("missing")


def test_partial_rolling_windows_use_converted_history_and_inclusive_lookahead(system):
    """One week of sparse observations drives a month-long look-back."""
    from tests.fixtures.transforms.trial_calculations import Coverage, Temperature
    from tests.unit.test_transforms_api import DEG_C, DEG_F, TEMPERATURE

    manager, client = system
    scope = "urn:trial:building"
    client.insert_graph(f"""
        <{scope}> a <urn:trial:Building> ; <{S223}hasProperty> <urn:trial:a>, <urn:trial:b> .
    """, source_id="trial-model")
    client.register_streams([
        dict(source_id="partial", stream_name="scale"),
        *[dict(source_id="partial", stream_name=key, property_uri=f"urn:trial:{key}",
               unit=DEG_C, quantity_kind=TEMPERATURE) for key in ("a", "b")],
    ])
    # A second observation sits exactly on the last look-ahead boundary.
    # One microsecond later must be invisible.
    readings = {"scale": [(2 * DAY, 2.0), (5 * DAY, 3.0)],
                "a": [(0, 0.0), (4 * DAY, 50.0), (6 * DAY + HOUR, 100.0)],
                "b": [(DAY + HOUR, 10.0), (6 * DAY + HOUR + 1000, -100.0)]}
    manager.core.wait(manager.insert_timeseries_batch("partial", readings).receipt)
    sites = aq.Query().entity("urn:trial:Building", alias="site")
    sensors = sites.measurement(alias="sensor", quantity_kind=TEMPERATURE)
    convert = Temperature(name="deg-f", measurement=sensors, unit=DEG_F)
    scale = aq.Stream.from_source("partial", "scale")
    summary = Coverage(
        name="coverage", for_each=sites, inputs={"scale": scale, "temperatures": sensors},
        active_from=-HOUR, active_until=30 * DAY, scope_active={scope: {"active_until": 6 * DAY + 1}},
        parameters={"label": "default"}, scope_parameters={scope: {"label": "site"}},
    )

    # Simulate the canonical itself before installing it. Offline frames
    # supply Fahrenheit, while the server reads Celsius and converts.
    converted = {"a": [32.0, 122.0, 212.0], "b": [50.0, -148.0]}
    frames = {key: pl.DataFrame({"time": [t for t, _ in readings[key]], "value": values})
              for key, values in converted.items()}
    first = client.simulate(convert, scope="urn:trial:a")["canonical"]
    assert_frame_equal(first, Temperature.simulate(inputs={"measurement": frames["a"]})["canonical"],
                       check_exact=True)
    install(manager, convert)
    assert_frame_equal(first.select("time", "value"),
                       client.stream(uri=output_reference("deg-f", "urn:trial:a", "canonical")).dataframe(),
                       check_exact=True)

    # The proposal and deployment both follow the canonical stage.
    trial = client.simulate(summary)
    local = Coverage.simulate(
        inputs={"temperatures": frames, "scale": pl.DataFrame(
            readings["scale"], orient="row", schema=["time", "value"]).to_pandas()},
        ranges=[(-HOUR, 6 * DAY + 1)], scope=scope, parameters={"label": "site"},
    )
    assert trial["count"]["value"].to_list() == [1, 2, 2, 2, 3, 3, 4]
    assert trial["mean"]["value"].to_list() == [82, 82, 136, 204, 312]
    assert trial["note"]["text"][0].startswith(f"site {scope} 1969-12-04")
    install(manager, convert, summary)
    for port, output in trial.items():
        assert_frame_equal(output, local[port], check_exact=True)
        column = "text" if port == "note" else "value"
        stored = client.stream(uri=output_reference(summary.name, scope, port)).dataframe()
        assert_frame_equal(output.select("time", pl.col(column).alias("value")), stored, check_exact=True)
    assert client.simulate(summary, start=7 * DAY)["count"].is_empty()


def test_short_spans_do_not_transfer_readings_between_grid_points(system, monkeypatch):
    """Hourly anchors with a one-minute span leave 59-minute gaps."""
    from acquirium import simulation as trials

    manager, client = system
    plant = Plant(manager, client, "grid", write=False)
    plant.write("t1", [(0, 1), (HOUR // 2, 2), (HOUR, 3), (HOUR * 2, 4)])

    class Short(aq.Transform):
        inputs = ("probe",)
        window = aq.Rolling(lookback="1m", step="1h")
        outputs = {"point": aq.Output()}

        def calculate(self, inputs, context):
            return {"point": inputs["probe"]["value"].item()}

    proposal = Short(name="short", inputs={"probe": client.stream(uri=plant.ref("t1"))})
    times = []
    read = trials._inputs

    def audit(reader, bindings):
        for page in read(reader, bindings):
            times.extend(page["time"].to_physical().to_list())
            yield page

    monkeypatch.setattr(trials, "_inputs", audit)
    assert client.simulate(proposal)["point"]["value"].to_list() == [1, 3, 4]
    assert times == [0, HOUR, 2 * HOUR]


def test_compare_aligns_each_port_and_distinguishes_missing_from_empty(system):
    from tests.fixtures.transforms.trial_calculations import Production, Stats

    manager, client = system
    plant = Plant(manager, client, "comparison", second=False, write=False)
    plant.write("t1", [(hour * HOUR, float(hour)) for hour in range(5)])
    tank1, tank2 = [f"{plant.ns}tank{i}" for i in (1, 2)]
    baseline = Production(name="production", for_each=plant.tanks(), inputs={"probe": plant.turbidity()})
    # The old port has an installed reader. The candidate may remove it
    # in a trial even though a deployment would have to update the reader.
    reader = Stats(name="reader", for_each=plant.tanks(), inputs={"probe": baseline.output("old")})
    install(manager, baseline, reader)

    class Proposed(aq.Transform):
        inputs = ("probe",)
        outputs = {"n": aq.Output(), "t": aq.Output(value_kind="text"), "new": aq.Output(),
                   "kind": aq.Output(value_kind="text")}
        window = aq.Pointwise()

        def calculate(self, inputs, context):
            hour = context["output_time"].hour
            return {"n": [-0.0, 1.0000000000000002, None, 1.0, 2.0][hour],
                    "t": {1: "OK", 2: "new", 3: "ok"}.get(hour),
                    "new": 99 if hour == 3 else None,
                    "kind": "1" if hour == 0 else None}

    def proposal(name):
        return Proposed(name=name, for_each=plant.tanks(), inputs={"probe": client.stream(uri=plant.ref("t1"))})

    # Compare an edited definition or an independently named candidate.
    same = client.simulate(proposal("production"), scope=tank1, compare=True)
    named = client.simulate(proposal("candidate"), scope=tank1, compare="production")
    assert same.keys() == named.keys() == {"n", "t", "new", "old", "kind"}
    for port, frame in same.items():
        assert frame.columns == ["time", "stored", "simulated", "difference", "status"]
        assert_frame_equal(frame, named[port], check_exact=True)
    # Signed zero compares equal. One ULP is a real change. A text
    # spelling of the same number is a type change, with no difference.
    assert same["n"]["status"].to_list() == ["unchanged", "changed", "removed", "added", "added"]
    assert same["n"]["difference"].to_list() == [0.0, 2**-52, None, None, None]
    assert same["kind"].drop("time").rows() == [(1.0, "1", None, "changed")]
    assert same["t"]["time"].to_physical().to_list() == [HOUR, 2 * HOUR, 3 * HOUR]
    assert same["t"].drop("time").rows() == [
        ("OK", "OK", None, "unchanged"), (None, "new", None, "added"), ("OK", "ok", None, "changed")]
    assert same["old"].drop("time").rows() == [(2.0, None, None, "removed")]
    assert same["new"].drop("time").rows() == [(None, 99.0, None, "added")]

    empty = client.simulate(proposal("candidate"), scope=tank1, compare="production",
                            ranges=[(4 * HOUR, None)])
    assert empty["n"].drop("time").rows() == [(None, 2.0, None, "added")]
    assert all(frame.is_empty() for port, frame in empty.items() if port != "n")
    with pytest.raises(HTTPError, match="baseline 'candidate' is not installed"):
        client.simulate(proposal("candidate"), scope=tank1, compare=True)
    with pytest.raises(HTTPError, match="baseline.*no installed instance.*tank2"):
        client.simulate(proposal("candidate"), scope=tank2, compare="production")
    with pytest.raises(ValueError, match="compare"):
        client.simulate(proposal("candidate"), scope=tank1, compare=1)


def test_floating_point_reduction_is_independent_of_transfer_pages(system, monkeypatch):
    """An Arrow page boundary must not change the order of a floating-point reduction."""
    from acquirium.Server.app import app
    from tests.fixtures.transforms.trial_calculations import Stats

    manager, client = system
    plant = Plant(manager, client, "mean-pages", write=False, second=False)
    values = np.random.default_rng(17).normal(size=510).tolist()
    times = list(range(0, 510_000, 1000))
    plant.write("t1", list(zip(times, values)))
    mean = Stats(name="mean-pages", inputs={"probe": client.stream(uri=plant.ref("t1"))})
    install(manager, mean)

    local = Stats.simulate(inputs={"probe": pl.DataFrame({"time": times, "value": values})})
    for size in (512, 64, 17):
        monkeypatch.setattr(app.state, "read_batch_size", size)
        result = client.simulate(mean, compare=True)["mean"]
        assert result["stored"].item() == local["mean"]["value"].item()
        assert result["status"].item() == "unchanged", result["difference"].item()


def test_bucket_comparison_keeps_fault_text_and_all_rows_owned_by_the_anchor(system):
    import pandas as pd

    from tests.fixtures.transforms.trial_calculations import Clean

    manager, client = system
    plant = Plant(manager, client, "mixed", write=False, second=False)
    # Different time zones force pandas to use an object column. Keep
    # adjacent nanoseconds distinct, then correct the first in another zone.
    rows = pd.DataFrame({
        "time": [pd.Timestamp(1, tz="UTC"), pd.Timestamp(2, tz="America/Denver"),
                 pd.Timestamp(DAY - 1, tz="UTC"), pd.Timestamp(DAY, tz="UTC"),
                 pd.Timestamp(1, tz="America/Denver")],
        "value": [99.0, 3.0, "fault", 2.0, 1.0],
    })
    plant.write("t1", rows.itertuples(index=False, name=None))
    clean = Clean(name="clean", measurement=plant.turbidity())
    install(manager, clean)

    # A single anchor owns the entire day, including all three timestamps
    # outside the requested nanosecond. Shift only the numbers.
    selected = [(0, 1)]
    local = Clean.simulate(inputs={"measurement": rows}, ranges=selected)["canonical"]
    trial = client.simulate(clean, ranges=selected)["canonical"]
    assert_frame_equal(local, trial, check_exact=True)
    diff = client.simulate(clean, compare=True, parameters={"shift": 1}, ranges=selected)["canonical"]
    assert diff["time"].to_physical().to_list() == [1, 2, DAY - 1]
    assert diff.drop("time").rows() == [(1.0, 2.0, 1.0, "changed"),
                                        (3.0, 4.0, 1.0, "changed"),
                                        ("fault", "fault", None, "unchanged")]
    empty = client.simulate(clean, compare=True, ranges=[(1, DAY)])["canonical"]
    assert empty.is_empty() and empty.columns == diff.columns


def test_warn_only_when_a_selected_anchor_can_be_incomplete(system):
    import warnings

    from tests.fixtures.transforms.trial_calculations import Stats, Production

    manager, client = system
    plant = Plant(manager, client, "freshness", write=False)
    date = time_ns("2025-03-05")
    plant.write("t1", [(date - HOUR, 1.0), (date, 2.0)])
    source = {"probe": client.stream(uri=plant.ref("t1"))}
    baseline = Stats(name="production_pca", inputs=source)
    install(manager, baseline)
    client.pause(baseline.name, wait=True)
    plant.write("t1", [(date, 5.0)])
    assert client.scopes(baseline.name, ready_only=True) == [baseline.name]
    with warnings.catch_warnings():
        warnings.filterwarnings("error", message="Stored results.*", category=UserWarning)
        early = client.simulate(baseline, ranges=[(None, date)], compare=True)
    assert early["mean"]["status"].to_list() == ["unchanged"]
    with pytest.warns(UserWarning, match="Stored results for production_pca may be incomplete "
                                         "from 2025-03-05 00:00 UTC onward"):
        late = client.simulate(baseline, ranges=[(date, None)], compare=True)
    assert late["mean"].drop("time").rows() == [(2, 5, 3, "changed")]

    # Redefine under the pause: now no anchor of this version is current.
    install(manager, Production(name=baseline.name, inputs=source))
    with pytest.warns(UserWarning, match="incomplete for the entire selected period"):
        client.simulate(baseline, ranges=[(None, date)], compare=True)


def test_compare_returns_while_the_install_is_waiting_for_a_backfill(tmp_path, monkeypatch):
    """Hold the second pass in a real worker, including the installer's lock."""
    from concurrent.futures import ThreadPoolExecutor
    import time
    import warnings

    from tests.fixtures.transforms.trial_calculations import HoldBuild, Stats

    from functools import partial
    from acquirium.core import Core

    # Force a second pass in this test without exposing the engine budget in config.
    monkeypatch.setattr("acquirium.Server.manager.Core", partial(Core, pass_rows=1))
    with epoch_server(tmp_path / "data") as (manager, _, client):
        plant = Plant(manager, client, "building", second=False, write=False)
        second = time_ns("2025-03-05")
        plant.write("t1", [(second - DAY, 2.0), (second, 5.0)])
        source = {"probe": client.stream(uri=plant.ref("t1"))}
        gate = tmp_path / "release"
        deployed = HoldBuild(name="daily", inputs=source, parameters={"gate": str(gate)})
        candidate = Stats(name="daily", inputs=source)

        def compare():
            """Check readiness and compare either side of the published frontier."""
            assert client.scopes("daily", ready_only=True) == ["daily"]
            assert client.scopes(candidate, ready_only=True) == ["daily"]
            with warnings.catch_warnings():
                warnings.filterwarnings("error", message="Stored results.*", category=UserWarning)
                early = client.simulate(candidate, ranges=[(None, second)], compare=True)
            assert early["mean"]["status"].to_list() == ["unchanged"]
            with pytest.warns(UserWarning, match="from 2025-03-05 00:00 UTC onward"):
                late = client.simulate(candidate, ranges=[(second, None)], compare=True)
            assert late["mean"].drop("time").rows() == [(None, 5, None, "added")]

        # With a one-row budget the first day publishes before the
        # worker starts the second. Neither scope lookup nor comparison
        # can wait on the install, which cannot complete until released.
        with ThreadPoolExecutor(max_workers=2) as pool:
            installation = pool.submit(install, manager, deployed)
            try:
                deadline = time.monotonic() + 20
                while not gate.with_suffix(".started").exists():
                    assert not installation.done() and time.monotonic() < deadline
                    time.sleep(0.02)
                assert manager.core.engine.status()["backfilling"]
                pool.submit(compare).result(timeout=10)
                assert not installation.done()
            finally:
                gate.touch()
            installation.result(timeout=20)
        current = client.simulate(candidate, compare=True)
        assert current["mean"]["status"].to_list() == ["unchanged", "unchanged"]


@pytest.fixture
def streaming(system):
    """Use a real socket for backpressure. TestClient buffers the full response."""
    import socket
    import threading

    import uvicorn
    from acquirium.Server.app import app

    manager, _ = system
    config = uvicorn.Config(app, lifespan="off", log_config=None, access_log=False, ws="none")
    server = uvicorn.Server(config)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        thread.start()
        try:
            client = aq.Acquirium(server_port=port, health_timeout=10)
            try:
                yield manager, client
            finally:
                client.client._http.close()
        finally:
            server.should_exit = True
            thread.join(timeout=10)
            assert not thread.is_alive()


def test_correction_during_first_window_cannot_change_later_inputs_or_baseline(streaming, monkeypatch):
    from threading import Event

    from acquirium.Server import simulation
    from acquirium.Server.app import app
    from tests.fixtures.transforms.trial_calculations import Stats

    manager, client = streaming
    plant = Plant(manager, client, "race", write=False)
    plant.write("t1", [(i * HOUR, float(i)) for i in range(4)])
    source = {"probe": client.stream(uri=plant.ref("t1"))}
    install(manager, Stats(name="race", inputs=source))
    monkeypatch.setattr(app.state, "read_batch_size", 2)
    corrected = Event()
    epochs = []
    original = simulation._pages

    def gate(snapshot, *args):
        """Prevent any read of the second half until the new epoch publishes."""
        for page in original(snapshot, *args):
            epochs.append(snapshot.epoch)
            yield page
            assert corrected.wait(20), "the client buffered past the first window"

    class Concurrent(Stats):
        def calculate(self, inputs, context):
            if not corrected.is_set():
                plant.write("t1", [(3 * HOUR, 99.0)])
                corrected.set()
            return super().calculate(inputs, context)

    with monkeypatch.context() as patch:
        patch.setattr(simulation, "_pages", gate)
        result = client.simulate(Concurrent(name="race", inputs=source), compare=True)
    assert len(epochs) >= 4 and len(set(epochs)) == 1
    assert result["mean"]["simulated"].to_list() == [0, 1, 2, 3]
    assert result["mean"]["stored"].to_list() == [0, 1, 2, 3]
    assert result["mean"]["status"].to_list() == ["unchanged"] * 4
    # The subsequent snapshot sees the correction on both sides.
    now = client.simulate(Stats(name="race", inputs=source), compare=True)
    assert now["mean"]["simulated"].to_list() == now["mean"]["stored"].to_list() == [0, 1, 2, 99]


def test_failure_releases_stream_and_never_publishes_or_runs_downstream(streaming, tmp_path, monkeypatch):
    import traceback
    from threading import Event

    from acquirium.Server import simulation
    from acquirium.Server.app import app
    from tests.fixtures.transforms.trial_calculations import Recorded

    manager, client = streaming
    plant = Plant(manager, client, "read-only", write=False)
    observations = [(0, 1.0), (HOUR, 2.0), (2 * HOUR, 3.0)]
    plant.write("t1", observations)
    source = {"probe": client.stream(uri=plant.ref("t1"))}
    log = tmp_path / "calls"
    params = {"log": str(log)}
    deployed = Recorded(name="current", inputs=source, parameters=params)
    downstream = Recorded(name="reader", inputs={"probe": deployed.output("value")}, parameters=params)
    install(manager, deployed, downstream)
    assert sorted(log.read_text().split()) == ["current"] * 3 + ["reader"] * 3
    log.write_text("")

    def state():
        """Read both visible values and identities, even for unchanged recomputations."""
        engine = manager.core.engine
        snapshot = engine.snapshot()
        streams = snapshot.describe()
        rows = pl.DataFrame(snapshot.read([row["stream"] for row in streams]))
        return (engine.status()["accepted"], snapshot.epoch, snapshot.plan(), snapshot.plan_versions(),
                snapshot.catalog_revision, streams, rows.rows(), manager.transforms.list(),
                manager.graph_store.graph_status()["source_version"],
                {name: set(manager.graph_store.data_graph(name))
                 for name in manager.graph_store.transform_sources()}, log.read_text())

    # Both preview routes must stop at impact analysis even for a new
    # transform with eligible windows and a visible calculation side effect.
    from types import SimpleNamespace
    from acquirium.Server import app as api
    from unittest.mock import Mock
    from acquirium.Server.actors import ActorSupervisor

    module = tmp_path / "trial.py"
    module.write_text(Path("tests/fixtures/transforms/trial_calculations.py").read_text() +
                      f'\ntrial = Recorded(name="new", parameters={params!r}, '
                      f'inputs={{"probe": aq.Stream.from_source({plant.source!r}, "t1")}})\n')
    # A configuration loaded without a file, as ``LoadedConfig`` holds it.
    config = SimpleNamespace(data={"transforms": [{"spec": f"{module}:trial"}]}, path=None)
    before = state()
    with monkeypatch.context() as patch:
        patch.setattr(api, "load_active_config", lambda: config)
        patch.setattr(app.state, "actors", ActorSupervisor(manager.core, Mock(children=Mock(return_value=[])), directory=tmp_path), raising=False)
        assert client.preview(Recorded(name="new", inputs=source, parameters=params))[0]["dry_run"]
        assert client.reload(dry_run=True)["transforms"]["dry_run"]
    assert state() == before

    # Track only the server's reference to the snapshot. Keeping an
    # exception and its traceback alive must not keep that reference.
    released = Event()
    resolved = manager.transforms.trial_bindings

    class Pin:
        def __init__(self, snapshot):
            self.snapshot = snapshot
            weakref.finalize(self, released.set)

        def __getattr__(self, name):
            return getattr(self.snapshot, name)

    def tracked(proposal):
        snapshot, *rest = resolved(proposal)
        return Pin(snapshot), *rest

    monkeypatch.setattr(manager.transforms, "trial_bindings", tracked)
    monkeypatch.setattr(app.state, "read_batch_size", 2)
    calls = []
    failed = Event()

    class Candidate(aq.Transform):
        inputs = ("probe",)
        outputs = {"value": aq.Output()}
        window = aq.Pointwise()

        def calculate(self, inputs, context):
            hour = context["output_time"].hour
            calls.append(hour)
            if hour == 1 and context["parameters"].get("fail"):
                failed.set()
                raise ArithmeticError("bad calibration")
            return {"value": inputs["probe"]["value"].item() + 10}

    candidate = Candidate(name="current", inputs=source)
    with pytest.raises(HTTPError, match="not installed"):
        client.simulate(candidate, compare="unknown")
    assert released.wait(5)
    released.clear()
    result = client.simulate(candidate, compare=True)
    assert result["value"]["status"].to_list() == ["changed"] * 3
    assert released.wait(5)
    assert state() == before

    original = simulation._pages

    def wait_for_error(*args):
        """Keep the response open with more data outstanding at the exception."""
        for page in original(*args):
            yield page
            assert failed.wait(10)

    frames = {"probe": pl.DataFrame(observations, orient="row", schema=["time", "value"])}
    monkeypatch.setattr(simulation, "_pages", wait_for_error)
    for local in (True, False):
        for ranges, expected in ((None, [0, 1]), ([(HOUR, HOUR + 1)], [1])):
            calls.clear()
            released.clear()
            failed.clear()
            with pytest.raises(ArithmeticError, match="bad calibration") as exc:
                if local:
                    Candidate.simulate(inputs=frames, scope="current", parameters={"fail": True}, ranges=ranges)
                else:
                    client.simulate(candidate, compare=True, parameters={"fail": True}, ranges=ranges)
            assert calls == expected
            note, = exc.value.__notes__
            assert ("Candidate" if local else "current") in note and "scope 'current'" in note
            assert "1970-01-01T01:00:00" in note and f"ranges=[({HOUR}, {HOUR + 1})]" in note
            assert traceback.extract_tb(exc.value.__traceback__)[-1].name == "calculate"
            if not local:
                assert released.wait(5)
                assert state() == before


def test_compare_failed_baseline_then_retire_its_input(system, tmp_path):
    """Comparison must neither retry a failed worker nor hide its incomplete history."""
    from tests.fixtures.transforms.trial_calculations import Recorded, Stats

    manager, client = system
    plant = Plant(manager, client, "failed-trial", second=False)
    source = {"probe": client.stream(uri=plant.ref("t1"))}
    # A directory cannot be opened as the worker's append-only file.
    failed = Recorded(name="failed-reader", inputs=source, parameters={"log": str(tmp_path)})
    install(manager, failed)
    assert manager.transforms.inspect(failed.name)["status"] == "failed"
    before = manager.core.engine.status()["accepted"]
    proposed = Stats(name=failed.name, inputs=source)
    with pytest.warns(UserWarning, match="may be incomplete"):
        trial = client.simulate(proposed, compare=True)
    assert trial["mean"]["simulated"].to_list() == [2.0]
    assert manager.core.engine.status()["accepted"] == before
    assert manager.transforms.inspect(failed.name)["status"] == "failed"

    target = dict(source_id=plant.source, stream_name="t1")
    preview = client.preview_stream_deletion(**target)
    assert any(t["name"] == failed.name for t in preview["transforms"])
    deletion = client.delete_stream(**target, expect=preview["expect"])
    assert deletion["status"] == "deleted"
    manager.transforms.catch_up()
    assert plant.values(plant.ref("t1")) == []
    assert manager.transforms.inspect(failed.name)["instances"][0]["status"] == "waiting"
    assert client.scopes(proposed, ready_only=True) == []
    install(manager, proposed)
    assert client.scopes(failed.name, ready_only=True) == []
    client.register_streams([dict(**target, property_uri=f"{plant.ns}p1")])
    plant.write("t1", [(0, 42.0)])
    manager.core.wait_for(manager.core.engine.status()["accepted"], built=True)
    assert client.scopes(failed.name, ready_only=True) == [failed.name]
    assert plant.values(output_reference(failed.name, failed.name, "mean")) == [42.0]


def test_sparse_trial_pages_match_direct_window_membership():
    """Differential check for merged ranges, pre-epoch grids and page seams."""
    from random import Random

    from acquirium.Server.simulation import _spans
    from acquirium.simulation import _windows, selection
    from acquirium.transform_spec import WindowShape

    rng = Random(438)
    for i in range(600):
        step = rng.randrange(1, 15)
        width = step if i % 3 == 0 else 1
        origin = rng.randint(-20, 20)
        before, after = (0, 0) if width > 1 else (rng.randint(0, 17), rng.randint(0, 9))
        shape = WindowShape(step, origin, width, before, after)
        times = sorted(set(rng.randint(-70, 70) for _ in range(34)))
        bounds = sorted(rng.sample(range(-61, 62), 2))
        ranges = [tuple(sorted(rng.sample(range(-61, 62), 2))) for _ in range(4)]
        expected = []
        for anchor in range(*bounds):
            if (anchor - origin) % step or not any(lo <= anchor < hi for lo, hi in ranges):
                continue
            rows = [t for t in times if anchor - before <= t < anchor + width + after]
            if rows:
                expected.append((anchor, rows))

        selected = selection(ranges, *bounds)
        spans = _spans(shape, selected, inputs=True)
        assert all(b < c for (_, b), (c, _) in zip(spans, spans[1:]))
        pages = []
        for lo, hi in spans:
            stamps = [t for t in times if lo <= t < hi]
            if stamps:
                frame = pl.DataFrame(dict(time=stamps, stream="x", role="a"))
                pages.extend(frame.iter_slices(rng.randint(1, 11)))
        actual = [(a, f["time"].to_list()) for a, f in _windows(shape, selected, pages)]
        assert actual == expected, (i, shape, selected)

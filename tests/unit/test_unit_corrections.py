"""Correcting the unit of experiment variables and streams.

A correction changes how recorded numbers are read, never the numbers. A
variable or stream with recorded values needs ``relabel=True``; omitting a
unit keeps it, and ``None`` clears it.
"""
from contextlib import closing
import json
import os
from pathlib import Path
import subprocess
import sys
import warnings
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock
from uuid import uuid4

import pytest
from requests import HTTPError

from acquirium.internals.internals_namespaces import HAS_UNIT

QUDT = "http://qudt.org/vocab/unit/"
T0 = datetime(2026, 3, 1, tzinfo=timezone.utc)


def named(prefix):
    return f"{prefix} {uuid4().hex[:8]}"


def point_units(ac, ref):
    """The units a run stream's point carries, as transforms read them."""
    rows = ac.client.sparql_query(f"SELECT ?u WHERE {{ <{ref}__point> <{HAS_UNIT}> ?u }}",
                                  wait_for_fresh=True)["rows"]
    return sorted(str(row[0]) for row in rows)


def record_samples(ac, study, variable, values):
    """One finished run with hourly samples of ``variable``; returns its stream."""
    run = study.start()
    receipt = ac.client.record_experiment_batch(run.run_id, [{
        "form": "samples", "variable_id": variable.variable_id,
        "samples": [[(T0 + timedelta(hours=i)).isoformat(), value] for i, value in enumerate(values)]}])
    run.finish()
    return receipt[0]["stream_uri"]


@pytest.mark.parametrize("kind", ["scalar", "timeseries"])
def test_an_unused_variable_unit_is_set_changed_kept_and_cleared(ac, kind):
    name = named(f"unused {kind}")
    study = ac.study.define(name)

    def declare(**options):
        return getattr(study.output("pressure"), kind)(**options)

    pressure = declare(unit="PSI")
    assert pressure.unit == "PSI"
    # No observations in any run: a declaration corrects the unit.
    assert declare(unit="KiloPA") is pressure and pressure.unit == "KiloPA"
    # Omitting the unit keeps it.
    assert declare() is pressure and pressure.unit == "KiloPA"
    assert ac.study.get(name).output["pressure"].unit == "KiloPA"
    # None clears it, and a cleared unit is absent, not dimensionless.
    assert declare(unit=None) is pressure and pressure.unit is None
    assert declare().unit is None
    assert ac.study.get(name).output["pressure"].unit is None
    assert declare(unit="PSI").unit == "PSI"
    # Other fields stay fixed.
    with pytest.raises(HTTPError, match="declared differently"):
        declare(unit="PSI", description="changed")
    with pytest.raises(TypeError, match="relabel"):
        declare(unit="KiloPA", relabel="yes")
    assert ac.study.get(name).output["pressure"].unit == "PSI"
    # A new variable declared without a unit has none.
    assert getattr(study.output("other"), kind)().unit is None


def test_a_recorded_scalar_needs_relabel_and_keeps_its_values(ac):
    name = named("recorded scalar")
    study = ac.study.define(name)
    pressure = study.output("pressure").scalar(unit="PSI")
    run = study.start()
    pressure.record(14.7)
    run.finish()

    def values():
        return ac.study.get(name).experiments.scalars("pressure")["pressure"].to_list()

    # The run is finished: its observation still counts.
    with pytest.raises(HTTPError, match=r"1 observation\(s\) in 1 run\(s\).*relabel=True") as refused:
        study.output("pressure").scalar(unit="KiloPA")
    assert refused.value.response.status_code == 400
    assert pressure.unit == "PSI" and ac.study.get(name).output["pressure"].unit == "PSI"
    # Another spelling of the same unit changes nothing and needs no flag.
    assert study.output("pressure").scalar(unit=QUDT + "PSI").unit == "PSI"

    assert study.output("pressure").scalar(unit="KiloPA", relabel=True) is pressure
    assert pressure.unit == "KiloPA" and ac.study.get(name).output["pressure"].unit == "KiloPA"
    assert values() == [14.7]
    with pytest.raises(HTTPError, match="relabel=True"):
        study.output("pressure").scalar(unit=None)
    assert study.output("pressure").scalar(unit=None, relabel=True).unit is None
    assert ac.study.get(name).output["pressure"].unit is None
    assert values() == [14.7]
    # relabel is checked per call and never stored.
    assert "relabel" not in ac.study.get(name).output["pressure"].metadata


def test_a_recorded_time_series_relabels_every_run_stream_and_keeps_readings(ac):
    name = named("recorded series")
    study = ac.study.define(name)
    flow = study.output("flow").timeseries(unit="L-PER-SEC")
    refs = [record_samples(ac, study, flow, [1.0, 2.0]), record_samples(ac, study, flow, [3.0])]
    before = [ac.client.timeseries_df(ref)["value"].to_list() for ref in refs]
    assert [point_units(ac, ref) for ref in refs] == [[QUDT + "L-PER-SEC"]] * 2

    with pytest.raises(HTTPError, match=r"2 observation\(s\) in 2 run\(s\)"):
        study.output("flow").timeseries(unit="M3-PER-HR")
    assert [point_units(ac, ref) for ref in refs] == [[QUDT + "L-PER-SEC"]] * 2

    study.output("flow").timeseries(unit="M3-PER-HR", relabel=True)
    assert flow.unit == "M3-PER-HR"
    assert [point_units(ac, ref) for ref in refs] == [[QUDT + "M3-PER-HR"]] * 2
    assert [ac.client.timeseries_df(ref)["value"].to_list() for ref in refs] == before
    # A run after the correction records in the corrected unit.
    later = record_samples(ac, study, flow, [4.0])
    assert point_units(ac, later) == [QUDT + "M3-PER-HR"]

    study.output("flow").timeseries(unit=None, relabel=True)
    assert [point_units(ac, ref) for ref in [*refs, later]] == [[], [], []]
    assert [ac.client.timeseries_df(ref)["value"].to_list() for ref in refs] == before


def test_a_correction_must_convert_to_the_streams_a_variable_references(ac):
    from acquirium.Client.streams import Stream

    site = f"site-{uuid4().hex[:8]}"
    ac.register_streams([{"source_id": site, "stream_name": "temperature", "unit": "DEG_C"}])
    ref = str(ac.reference_uri(site, "temperature"))
    study = ac.study.define(named("references"))
    source = study.input("source").timeseries(unit="DEG_C")
    run = study.start()
    source.record(Stream(ref).between(T0, T0 + timedelta(days=1)))
    run.finish()
    with pytest.raises(HTTPError, match="does not convert"):
        study.input("source").timeseries(unit="KiloPA", relabel=True)
    assert source.unit == "DEG_C"
    assert study.input("source").timeseries(unit="DEG_F", relabel=True).unit == "DEG_F"


def test_a_correction_committed_during_a_first_recording_reaches_its_run_stream(tmp_path, monkeypatch):
    """A recording prepared before a correction commits after it: its run
    stream must carry the corrected unit, not the one it was prepared with."""
    from acquirium.Experiments import ExperimentStore
    from acquirium.Server.manager import Manager
    from acquirium.Storage import graph_store

    monkeypatch.setattr(graph_store, "BUNDLED_FILES", ())
    monkeypatch.setattr(Manager, "_build_embedding_indexes", lambda self: None)
    with closing(Manager(data_dir=tmp_path, exact_only=True)) as manager:
        ledger = manager.experiments
        study = ledger.define("race")["template_id"]
        pascal, kilopascal = QUDT + "PA", QUDT + "KiloPA"
        variable = ledger.declare(study, "pressure", "output", "timeseries", {"unit": pascal})["variable_id"]
        run = ledger.start(study, {})["run_id"]
        original = ExperimentStore._write_recording

        def correct_first(self, *args, **kwargs):
            # The recording is prepared; the correction finds no observation
            # yet and commits without relabel.
            ledger.declare(study, "pressure", "output", "timeseries", {"unit": kilopascal})
            return original(self, *args, **kwargs)

        monkeypatch.setattr(ExperimentStore, "_write_recording", correct_first)
        (receipt,) = ledger.record_batch(run, [{"form": "samples", "variable_id": variable,
                                                "samples": [[T0.isoformat(), 101.3]]}])
        monkeypatch.setattr(ExperimentStore, "_write_recording", original)
        ledger.publish_queued_metadata()
        rows = manager.graph_store.sparql_query(
            f"SELECT ?u WHERE {{ <{receipt['stream_uri']}__point> <{HAS_UNIT}> ?u }}")["rows"]
        assert [str(row[0]) for row in rows] == [kilopascal]
        # Now the variable has an observation: another change needs relabel.
        with pytest.raises(ValueError, match="relabel=True"):
            ledger.declare(study, "pressure", "output", "timeseries", {"unit": pascal})


# ── Streams ──────────────────────────────────────────────────────────────


def stream_unit(ac, ref):
    """A stream's unit as reads take it: its own, else its property's."""
    from acquirium.internals.internals_namespaces import HAS_EXTERNAL_REFERENCE
    rows = ac.client.sparql_query(f"""SELECT ?u WHERE {{
        OPTIONAL {{ ?p <{HAS_EXTERNAL_REFERENCE}> <{ref}> . OPTIONAL {{ ?p <{HAS_UNIT}> ?pu . }} }}
        OPTIONAL {{ <{ref}> <{HAS_UNIT}> ?ru . }}
        BIND(COALESCE(?ru, ?pu) AS ?u) }}""", wait_for_fresh=True)["rows"]
    units = {str(row[0]) for row in rows if row[0] is not None}
    assert len(units) <= 1, units
    return next(iter(units), None)


def registered(ac, unit="DEG_C", **extra):
    source = f"lab-{uuid4().hex[:8]}"
    ac.register_streams([{"source_id": source, "stream_name": "probe", "unit": unit, **extra}])
    return source, ac.stream(source, "probe")


def test_a_stream_unit_is_corrected_with_relabel_and_keeps_its_readings(ac):
    from acquirium.Client.client import UnitRelabelRequired

    source, probe = registered(ac)
    ref = probe.stream_uri
    # No readings yet: no flag needed.
    assert ac.correct_unit(probe, "DEG_F")["changed"] is True
    assert stream_unit(ac, ref) == QUDT + "DEG_F"
    ac.insert_timeseries(source, "probe", [(T0, 212.0), (T0 + timedelta(hours=1), 32.0)])
    raw = probe.dataframe()["value"].to_list()
    assert raw == [212.0, 32.0]

    with pytest.raises(UnitRelabelRequired, match="relabel=True"):
        ac.correct_unit(probe, "K")
    with pytest.raises(UnitRelabelRequired):
        probe.insert_metadata({"unit": "K"})
    assert stream_unit(ac, ref) == QUDT + "DEG_F"
    # Another spelling of the unit it has changes nothing.
    assert ac.correct_unit(probe, QUDT + "DEG_F")["changed"] is False

    result = ac.correct_unit(probe, "K", relabel=True)
    assert result["before"] == QUDT + "DEG_F" and result["after"] == QUDT + "K" and result["recorded"] == 1
    assert stream_unit(ac, ref) == QUDT + "K"
    assert probe.dataframe()["value"].to_list() == raw

    # Clearing removes the unit everywhere it was asserted, the
    # registration's source graph included: nothing comes back.
    probe.insert_metadata({"unit": None}, relabel=True)
    assert stream_unit(ac, ref) is None
    point = f"{ref}__point"
    assert not [row for row in ac.client.asserted_values([point])[point] if row[0] == str(HAS_UNIT)]
    ac.insert_metadata(point, {"note": "checked"})
    assert stream_unit(ac, ref) is None
    assert probe.dataframe()["value"].to_list() == raw
    with pytest.raises(TypeError, match="relabel"):
        ac.correct_unit(probe, "K", relabel="yes")
    # A bad key beside the unit fails the call before the unit changes.
    for write in (lambda: probe.insert_metadata({"unit": "K", "bad key": 1}, relabel=True),
                  lambda: ac.insert_metadata(point, {"unit": "K", "bad key": 1}, relabel=True)):
        with pytest.raises(ValueError, match="bad key"):
            write()
        assert stream_unit(ac, ref) is None
    # Units and other keys in one call.
    ac.insert_metadata(point, {"unit": "K", "checked_by": "day shift"}, relabel=True)
    assert stream_unit(ac, ref) == QUDT + "K"


def test_a_registration_never_undoes_an_explicit_correction(ac):
    source, probe = registered(ac)
    ref = probe.stream_uri
    ac.insert_timeseries(source, "probe", [(T0, 20.0)])
    ac.correct_unit(probe, "DEG_F", relabel=True)

    def register(**fields):
        conflicting = fields.get("unit") not in (None, "DEG_F")
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            found = ac.register_streams([{"source_id": source, "stream_name": "probe", **fields}])
        assert any("keeps its corrected unit" in str(w.message) for w in caught) == conflicting
        return found

    found = register(unit="DEG_C")
    assert found["unit_conflicts"] == [{"source_id": source, "stream_name": "probe",
                                        "supplied": QUDT + "DEG_C", "retained": QUDT + "DEG_F"}]
    assert stream_unit(ac, ref) == QUDT + "DEG_F"
    # Readings are still accepted as sent.
    ac.insert_timeseries(source, "probe", [(T0 + timedelta(hours=1), 21.0)])
    assert probe.dataframe()["value"].to_list() == [20.0, 21.0]
    # Omitting the unit, or agreeing with the correction, is no conflict.
    assert register()["unit_conflicts"] == []
    assert register(unit="DEG_F")["unit_conflicts"] == []
    # Repeating the conflict reports it again; it never acknowledges itself.
    assert len(register(unit="DEG_C")["unit_conflicts"]) == 1
    assert stream_unit(ac, ref) == QUDT + "DEG_F"

    # An explicit clear is a correction too.
    ac.correct_unit(probe, None, relabel=True)
    assert register(unit="DEG_C")["unit_conflicts"][0]["retained"] is None
    assert stream_unit(ac, ref) is None


def test_a_stream_on_a_shared_property_is_corrected_alone(ac):
    from acquirium.Client.client import UnitRelabelRequired

    prop = f"urn:unit-test:{uuid4().hex[:8]}:temperature"
    source = f"lab-{uuid4().hex[:8]}"
    ac.register_streams([{"source_id": source, "stream_name": name, "property_uri": prop, "unit": "DEG_C"}
                         for name in ("a", "b")])
    a, b = (ac.stream(source, name) for name in ("a", "b"))
    ac.insert_timeseries(source, "a", [(T0, 1.0)])
    with pytest.raises(UnitRelabelRequired):
        ac.correct_unit(a, "DEG_F")
    assert ac.correct_unit(a, "DEG_F", relabel=True)["target"] == a.stream_uri
    assert (stream_unit(ac, a.stream_uri), stream_unit(ac, b.stream_uri)) == (QUDT + "DEG_F", QUDT + "DEG_C")
    with pytest.raises(HTTPError, match="does not convert"):
        ac.correct_unit(a, "KiloPA", relabel=True)
    with pytest.raises(HTTPError, match="cannot have no unit"):
        ac.correct_unit(a, None, relabel=True)
    # Back to the property's unit: the stream reads the property again.
    ac.correct_unit(a, "DEG_C", relabel=True)
    assert stream_unit(ac, a.stream_uri) == QUDT + "DEG_C"
    # A property correction covers every stream reading its unit. A stream
    # with a unit of its own keeps it, which must still convert.
    ac.correct_unit(b, "DEG_F")
    with pytest.raises(HTTPError, match="does not convert"):
        ac.correct_unit(prop, "KiloPA", relabel=True)
    assert stream_unit(ac, a.stream_uri) == QUDT + "DEG_C"
    with pytest.raises(UnitRelabelRequired):
        ac.correct_unit(prop, "K")
    # The property's unit changes how ``a`` is read; ``b`` keeps the unit
    # it is stored in, and reads of the property convert it.
    result = ac.correct_unit(prop, "K", relabel=True)
    assert result["streams"] == [a.stream_uri]
    assert (stream_unit(ac, a.stream_uri), stream_unit(ac, b.stream_uri)) == (QUDT + "K", QUDT + "DEG_F")
    assert a.dataframe()["value"].to_list() == [1.0]


def test_a_driver_reports_a_kept_correction_and_keeps_collecting(tmp_path):
    from acquirium.Drivers.Driver import PollingIngestDriver
    from tests.epoch_helpers import epoch_server

    class Probe(PollingIngestDriver):
        unit = "DEG_C"
        first = 0

        def setup(self):
            self.step = self.first

        def read(self):
            self.declare("t", unit=self.unit)
            self.add("t", float(self.step), T0 + timedelta(minutes=self.step))
            self.step += 1

    def start(unit, first):
        driver = type("Probe", (Probe,), {"unit": unit, "first": first})(client, {
            "driver": {"source_id": "rig"}, "server": {"data_dir": str(tmp_path)},
            "__config_dir": str(tmp_path)})
        driver.setup()
        driver._after_setup()
        return driver

    def collected():
        manager.core.wait_for(manager.core.engine.status()["accepted"])
        return client.stream("rig", "t").dataframe()["value"].to_list()

    with epoch_server(tmp_path / "data") as (manager, http, client):
        driver = start("DEG_C", 0)
        driver.tick()
        assert driver.health()["unit_conflicts"] == []
        client.correct_unit(client.stream("rig", "t"), "DEG_F", relabel=True)

        # Restarted with its old declaration: the correction stays, the
        # stream stays active, and its readings are collected as sent.
        driver = start("DEG_C", 1)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            driver.tick()
        health = driver.health()
        assert health["unit_conflicts"] == [{"source_id": "rig", "stream_name": "t",
                                             "supplied": QUDT + "DEG_C", "retained": QUDT + "DEG_F"}]
        assert health["streams"] == {"total": 1, "active": 1}
        assert collected() == [0.0, 1.0]
        ref = client.stream("rig", "t").stream_uri
        assert stream_unit(client, ref) == QUDT + "DEG_F"

        # A running driver learns of a new correction it agrees with when
        # the graph changes (the runner's graph poll), and the warning clears.
        client.correct_unit(client.stream("rig", "t"), "DEG_C", relabel=True)
        driver._graph_changed()
        driver.tick()
        assert driver.health()["unit_conflicts"] == []
        client.correct_unit(client.stream("rig", "t"), "DEG_F", relabel=True)

        # Declaring the corrected unit clears the warning.
        driver = start("DEG_F", 2)
        driver.tick()
        assert driver.health()["unit_conflicts"] == []

    # The correction outlives a restart of the server, and a driver
    # restarted with its old declaration is warned again.
    with epoch_server(tmp_path / "data") as (manager, http, client):
        assert stream_unit(client, ref) == QUDT + "DEG_F"
        driver = start("DEG_C", 3)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            driver.tick()
        assert [c["retained"] for c in driver.health()["unit_conflicts"]] == [QUDT + "DEG_F"]
        assert stream_unit(client, ref) == QUDT + "DEG_F"


#: A canonical transform that presents the boiler's temperature in °C.
CELSIUS = (
    "import acquirium as aq\n"
    "import polars as pl\n"
    "class Same(aq.CanonicalTransform):\n"
    "    window = aq.Pointwise()\n"
    "    def calculate(self, readings, context):\n"
    "        return readings.select('time', 'value')\n"
    "def build(point):\n"
    "    t = aq.Query().measurement(alias='t', uri=point)\n"
    "    return Same(name='celsius', measurement=t, unit='http://qudt.org/vocab/unit/DEG_C')\n"
)
BOILER = "urn:unit-test:boiler:temperature"


def boiler(tmp_path, manager, client):
    """A boiler probe registered in °F with one reading of 212, and the
    canonical transform presenting it in °C installed."""
    from tests.transform_helpers import deploy, load

    module = tmp_path / "to_celsius.py"
    module.write_text(CELSIUS, encoding="utf-8")
    client.register_streams([{"source_id": "boiler", "stream_name": "t", "property_uri": BOILER,
                              "unit": "DEG_F", "quantity_kind": "Temperature"}])
    receipt, = client.insert_timeseries("boiler", "t", [(T0, 212.0)])["receipts"]
    client.wait(receipt)
    (state,) = deploy(manager, load(module).build(BOILER))
    assert state["status"] == "active"
    return client.stream("boiler", "t")


def canonical(manager, client, view=None):
    """The boiler's values as a query serves them, once every accepted
    request has published."""
    manager.core.wait_for(manager.core.engine.status()["accepted"])
    query = client.query().measurement(alias="t", uri=BOILER)
    return (query.data(view=view) if view else query.data())["t"]["value"].to_list()


def test_a_correction_recalculates_transforms_that_convert_the_stream(tmp_path):
    from tests.epoch_helpers import epoch_server

    with epoch_server(tmp_path / "data") as (manager, http, client):
        probe = boiler(tmp_path, manager, client)
        assert canonical(manager, client) == pytest.approx([100.0])
        # The probe reported Celsius all along: its 212 is 212 °C, not 100.
        client.correct_unit(probe, "DEG_C", relabel=True)
        assert canonical(manager, client) == pytest.approx([212.0])
        client.correct_unit(probe, "K", relabel=True)
        assert canonical(manager, client) == pytest.approx([212.0 - 273.15])
        # The stored reading is the number the probe sent.
        assert canonical(manager, client, view="raw") == [212.0]


# ── Interruption ─────────────────────────────────────────────────────────
#
# A correction is one graph transaction, then a recompile of the transforms
# (``Server/units.py``, "Interruption"). These stop it at each side of that
# boundary, in this process or by ending a server process outright, and check
# that the stream then reads its old unit or its corrected one, never a mix,
# and that derived values come to agree with it.


def test_a_correction_that_fails_to_write_leaves_the_stream_as_it_was(tmp_path, monkeypatch):
    """Removing the old unit and writing the new one and its record happen
    together or not at all; a clear is recorded, unlike a failed write."""
    from tests.epoch_helpers import epoch_server
    from acquirium.Server.units import UNIT_CORRECTION, corrections

    with epoch_server(tmp_path / "data") as (manager, http, client):
        client.register_streams([{"source_id": "lab", "stream_name": "probe", "unit": "DEG_C"}])
        probe = client.stream("lab", "probe")
        ref = probe.stream_uri
        store = manager.graph_store

        def failing(write):
            # The write of the new unit and its record fails; anything
            # the correction wrote before it must not stay.
            def update(text, **kwargs):
                if "INSERT DATA" in text and str(UNIT_CORRECTION) in text:
                    raise RuntimeError("graph write interrupted")
                return write(text, **kwargs)
            return update

        with monkeypatch.context() as patch:
            for name in ("sparql_update", "update_graphs"):
                patch.setattr(store, name, failing(getattr(store, name)))
            with pytest.raises(RuntimeError, match="graph write interrupted"):
                client.correct_unit(probe, "DEG_F")
        assert stream_unit(client, ref) == QUDT + "DEG_C"
        assert corrections(manager, [ref]) == {}
        # Repeated, it applies whole.
        assert client.correct_unit(probe, "DEG_F")["changed"]
        assert stream_unit(client, ref) == QUDT + "DEG_F"
        assert corrections(manager, [ref]) == {ref: QUDT + "DEG_F"}
        client.correct_unit(probe, None)
        assert stream_unit(client, ref) is None
        assert corrections(manager, [ref]) == {ref: None}


def test_metadata_reports_refresh_failures_after_unit_corrections(tmp_path, monkeypatch):
    from tests.epoch_helpers import epoch_server

    with epoch_server(tmp_path / "data") as (manager, _, client):
        _, probe = registered(client)
        point = f"{probe.stream_uri}__point"
        for target in (probe, point):
            for extra in ({}, {"note": "checked"}):
                with monkeypatch.context() as patch:
                    refresh = Mock(side_effect=[RuntimeError("compile interrupted"), {}, {}])
                    patch.setattr(manager.transforms, "refresh", refresh)
                    result = client.insert_metadata(target, {"unit": "DEG_F", **extra})
                assert "compile interrupted" in result["transform_reconciliation_error"]
                assert stream_unit(client, probe.stream_uri) == QUDT + "DEG_F"
                retry = client.insert_metadata(target, {"unit": "DEG_F"})
                assert "transform_reconciliation_error" not in retry
                client.correct_unit(probe, "DEG_C")


def test_a_retry_recompiles_after_a_correction_whose_recompile_failed(tmp_path, monkeypatch):
    """A correction that committed but did not recompile reports it, and a
    retry that finds the unit already corrected still recompiles, so derived
    values do not stay computed in the old unit."""
    from tests.epoch_helpers import epoch_server

    with epoch_server(tmp_path / "data") as (manager, http, client):
        probe = boiler(tmp_path, manager, client)
        assert canonical(manager, client) == pytest.approx([100.0])
        with monkeypatch.context() as patch:
            patch.setattr(manager.transforms, "refresh", Mock(side_effect=RuntimeError("compile interrupted")))
            result = client.correct_unit(probe, "DEG_C", relabel=True)
        assert result["changed"]
        assert "compile interrupted" in result["transform_reconciliation_error"]
        revision = manager.graph_store.graph_status()["source_version"]
        assert not manager.transforms.reflects_revision(revision)
        again = client.correct_unit(probe, "DEG_C", relabel=True)
        assert not again["changed"] and "transform_reconciliation_error" not in again
        assert manager.transforms.reflects_revision(manager.graph_store.graph_status()["source_version"])
        assert canonical(manager, client) == pytest.approx([212.0])


#: Runs a server on ``argv[1]`` and corrects the boiler probe to °C,
#: ending the process with status 17 where ``argv[2]`` says: as the graph
#: write begins, or after it committed, before the recompile.
_INTERRUPTED = """
import os, sys
from tests.epoch_helpers import epoch_server
from acquirium.Storage.graph_store import OxigraphGraphStore

data, stop = sys.argv[1], sys.argv[2]
with epoch_server(data) as (manager, http, client):
    if stop == "during the graph write":
        OxigraphGraphStore.update_graphs = lambda *args, **kwargs: os._exit(17)
    else:
        manager.transforms.reconcile = lambda: os._exit(17)
    client.correct_unit(client.stream("boiler", "t"), "DEG_C", relabel=True)
sys.exit(1)
"""


def run_interrupted(script, *args):
    """Run ``script`` in a Python process of its own from the repository,
    which must end with status 17: stopped, nothing closed or flushed."""
    root = Path(__file__).resolve().parents[2]
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, [str(root), os.environ.get("PYTHONPATH")]))}
    done = subprocess.run([sys.executable, "-c", script, *map(str, args)], cwd=root, env=env,
                          capture_output=True, text=True, timeout=600)
    assert done.returncode == 17, done.stderr[-4000:]
    return done.stdout


@pytest.mark.parametrize("stop", ["during the graph write", "after the graph write"])
def test_a_correction_interrupted_by_a_process_exit_is_whole_after_restart(tmp_path, stop):
    """A server process that ends during a correction's write keeps the old
    unit; one that ends after it, before recompiling, keeps the new unit and
    recompiles on restart. Either way a retry completes the correction, and
    the derived values follow the unit the stream reads."""
    from tests.epoch_helpers import epoch_server
    from acquirium.Server.units import corrections

    data = tmp_path / "data"
    with epoch_server(data) as (manager, http, client):
        ref = boiler(tmp_path, manager, client).stream_uri
        assert canonical(manager, client) == pytest.approx([100.0])
    run_interrupted(_INTERRUPTED, data, stop)
    written = stop == "after the graph write"
    with epoch_server(data) as (manager, http, client):
        # Recovery recompiled against the graph before anything read it;
        # a read would also recompile a stale plan first (``catch_up``).
        assert manager.transforms.reflects_revision(manager.graph_store.graph_status()["source_version"])
        assert stream_unit(client, ref) == QUDT + ("DEG_C" if written else "DEG_F")
        assert corrections(manager, [ref]) == ({ref: QUDT + "DEG_C"} if written else {})
        assert canonical(manager, client) == pytest.approx([212.0 if written else 100.0])
        assert canonical(manager, client, view="raw") == [212.0]
        again = client.correct_unit(client.stream("boiler", "t"), "DEG_C", relabel=True)
        assert again["changed"] is not written
        assert canonical(manager, client) == pytest.approx([212.0])
        assert corrections(manager, [ref]) == {ref: QUDT + "DEG_C"}


#: Records a time series in pascals on a disposable manager at ``argv[1]``,
#: prints the run stream, then corrects the variable to kilopascals and ends
#: with status 17 as delivery reaches the run stream's graph.
_INTERRUPTED_DELIVERY = """
import json, os, sys
from datetime import datetime, timezone
from acquirium.Server.manager import Manager
from acquirium.Storage import graph_store

graph_store.BUNDLED_FILES = ()
Manager._build_embedding_indexes = lambda self: None
QUDT = "http://qudt.org/vocab/unit/"
manager = Manager(data_dir=sys.argv[1], exact_only=True)
ledger = manager.experiments
study = ledger.define("rig")["template_id"]
variable = ledger.declare(study, "pressure", "output", "timeseries", {"unit": QUDT + "PA"})["variable_id"]
run = ledger.start(study, {})["run_id"]
(receipt,) = ledger.record_batch(run, [{"form": "samples", "variable_id": variable,
                                        "samples": [[datetime(2026, 3, 1, tzinfo=timezone.utc).isoformat(), 101.3]]}])
ledger.publish_queued_metadata()
print(json.dumps({"study": study, "stream": receipt["stream_uri"]}), flush=True)
experiments = manager.graph_store.source_graph_uri("experiments")
deliver = manager.graph_store.metadata_update

def stop_at_run_graph(update, *, graph_uri):
    if str(graph_uri) != str(experiments):
        os._exit(17)
    return deliver(update, graph_uri=graph_uri)

manager.graph_store.metadata_update = stop_at_run_graph
ledger.declare(study, "pressure", "output", "timeseries", {"unit": QUDT + "KiloPA"}, relabel=True)
ledger.publish_queued_metadata()
sys.exit(1)
"""


def test_an_interrupted_delivery_of_a_variable_correction_completes_on_restart(tmp_path, monkeypatch):
    """A variable's correction commits in the ledger with the patches of its
    run streams; a process that ends while delivering them delivers the rest
    on restart, so the run stream reads the corrected unit."""
    from acquirium.Server.manager import Manager
    from acquirium.Storage import graph_store

    data = tmp_path / "data"
    printed = json.loads(run_interrupted(_INTERRUPTED_DELIVERY, data).strip().splitlines()[-1])
    monkeypatch.setattr(graph_store, "BUNDLED_FILES", ())
    monkeypatch.setattr(Manager, "_build_embedding_indexes", lambda self: None)
    with closing(Manager(data_dir=data, exact_only=True)) as manager:
        manager.experiments.publish_queued_metadata()
        rows = manager.graph_store.sparql_query(
            f"SELECT ?u WHERE {{ <{printed['stream']}__point> <{HAS_UNIT}> ?u }}")["rows"]
        assert [str(row[0]) for row in rows] == [QUDT + "KiloPA"]
        # The declaration holds the corrected unit: declaring it again
        # changes nothing and needs no relabel, as the recorded run would.
        item = manager.experiments.declare(printed["study"], "pressure", "output", "timeseries",
                                           {"unit": QUDT + "KiloPA"})
        assert item["metadata"]["unit"] == QUDT + "KiloPA" and not item.get("created")


def test_a_correction_waits_for_an_admitted_write_and_holds_new_ones(tmp_path):
    """The relabel check sees a reading already on its way to the engine,
    and a reading that starts during the check arrives after the correction.
    The short waits assert that a thread is still blocked; none of them
    lets the test pass sooner."""
    import threading

    from acquirium.Storage.ledger import open_ledger
    from acquirium.Storage.stream_lifecycle import StreamLifecycle

    with closing(open_ledger(tmp_path / "ledger.duckdb")) as ledger:
        lifecycle = StreamLifecycle(ledger)
        events = []
        admitted, release, checked, finish = (threading.Event() for _ in range(4))

        def write(name, entered=None, leave=None):
            with lifecycle.admitting(["urn:s"]):
                if entered is not None:
                    entered.set()
                if leave is not None:
                    leave.wait()
                events.append(name)

        def correct():
            with lifecycle.holding(["urn:s"]):
                events.append("correction checked for readings")
                checked.set()
                finish.wait()
                events.append("correction written")

        first = threading.Thread(target=write, args=("first write reached the engine", admitted, release))
        first.start()
        admitted.wait()
        corrector = threading.Thread(target=correct)
        corrector.start()
        # The correction waits for the admitted write.
        assert not checked.wait(0.2)
        release.set()
        checked.wait()
        late = threading.Thread(target=write, args=("second write admitted",))
        late.start()
        # A write that starts during the correction waits for it.
        late.join(0.2)
        assert late.is_alive()
        finish.set()
        for thread in (first, corrector, late):
            thread.join()
        assert events == ["first write reached the engine", "correction checked for readings",
                          "correction written", "second write admitted"]


def test_driver_views_show_kept_units_on_active_streams():
    from acquirium.views import driver_inspection

    driver = {"name": "scada", "status": "running", "spec": "drivers.py:Scada", "started_at": "now",
              "sources": ["rig"], "streams": {"active": 2, "total": 2},
              "unit_conflicts": [{"source_id": "rig", "stream_name": "t", "supplied": QUDT + "DEG_C",
                                  "retained": None}]}
    lines = driver_inspection(driver)
    assert lines[lines.index("  rig/t") + 1:lines.index("  rig/t") + 3] == [
        f"    Driver supplies    <{QUDT}DEG_C>", "    Server keeps       no unit"]
    assert lines[4] == "  Streams              2 active of 2 declared"
    assert "Suspended" not in "\n".join(lines)


def test_physical_extent_covers_text_and_cleared_readings(tmp_path):
    from tests.epoch_helpers import epoch_server
    from acquirium.Server.units import _recorded
    from acquirium.internals.models import compute_stream_uri

    with epoch_server(tmp_path / "data") as (manager, _, client):
        client.register_streams([dict(source_id="text", stream_name=name, value_kind="text")
                                 for name in ("written", "unwritten")])
        refs = [str(compute_stream_uri("text", name)) for name in ("written", "unwritten")]
        assert _recorded(manager, []) == []
        client.insert_timeseries("text", "written", [(T0, "alarm")], wait=0)
        assert _recorded(manager, refs) == refs[:1]
        client.delete_timeseries("text", "written", [T0])
        assert _recorded(manager, refs) == []


def test_correction_sees_an_actor_write_already_in_validation(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from tests.epoch_helpers import epoch_server
    from acquirium.Server.actors import commit_transition
    from acquirium.Server.units import RelabelRequired
    from acquirium.internals.models import compute_stream_uri

    with epoch_server(tmp_path / "data") as (manager, _, client):
        client.register_streams([dict(source_id="actor:a", stream_name="out", unit="DEG_C")])
        ref = str(compute_stream_uri("actor:a", "out"))
        entered, release = Event(), Event()
        validate = manager._validate_refs

        def hold_validation(*args):
            result = validate(*args)
            entered.set()
            assert release.wait(30)
            return result

        monkeypatch.setattr(manager, "_validate_refs", hold_validation)
        with ThreadPoolExecutor(2) as pool:
            write = pool.submit(commit_transition, manager, "a", "first", "{}",
                                dict(stream_name=["out"], ts=[0], number=[1.0], text=[None]))
            try:
                assert entered.wait(10)
                correction = pool.submit(manager.correct_unit, ref, "DEG_F")
                with pytest.raises(TimeoutError):
                    correction.result(timeout=.3)
            finally:
                release.set()
            write.result(timeout=10)
            with pytest.raises(RelabelRequired):
                correction.result(timeout=10)

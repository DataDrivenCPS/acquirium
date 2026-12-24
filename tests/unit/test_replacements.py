"""Replacement identity, output ownership, and reads across plan changes.

These tests build compiler-level declarations: an ``aq.CanonicalTransform`` compiles to
a ``Declaration`` of kind "canonical" whose one port replaces its one input,
``measurement``. Each canonical here has one instance, for the test tank.
"""
from dataclasses import replace

import polars as pl
import pytest
from escapement import NotFound

from acquirium import replacements
from acquirium.transform_spec import FixedBucket, Pointwise, PythonFunction, Rolling
from acquirium.transforms import (
    CANONICAL_INPUT, CANONICAL_PORT, Declaration, Output, Replacement, Selection, output_query, output_reference,
)
from acquirium.internals.models import compute_stream_uri
from tests import transform_calculations
from tests import transform_helpers
from tests.transform_helpers import active, captured, declare, remove
from tests.epoch_helpers import epoch_server

NTU = "http://qudt.org/vocab/unit/NTU"
TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"
MINUTE = 60_000_000_000


DEG_C = "http://qudt.org/vocab/unit/DEG_C"
DEG_F = "http://qudt.org/vocab/unit/DEG_F"


TANK = "urn:replacement:tank"


def selection(ref, *, scope=TANK, unit=None, **kwargs):
    """Select one stored stream for the instance ``scope``."""
    bind = f" BIND(<{unit}> AS ?unit)" if unit else ""
    return Selection(
        f"SELECT ?stream ?scope ?unit WHERE {{ BIND(<{ref}> AS ?stream) BIND(<{scope}> AS ?scope){bind} }}",
        scope="scope", unit="unit" if unit else None, **kwargs,
    )


def canonical(name, ref, function, *, unit=None, window=None, **kwargs):
    """A canonical whose one instance, for the test tank, replaces the stream ``ref``."""
    return Declaration(
        name=name, inputs={CANONICAL_INPUT: selection(ref)},
        outputs={CANONICAL_PORT: Replacement(of=CANONICAL_INPUT, unit=unit)},
        function=function, window=window or Pointwise(), **kwargs,
    )


FUNCTION = PythonFunction("calculation.py", "0" * 64, "Clean")


def test_declaration_roundtrip():
    transform = canonical("clean", "urn:raw", FUNCTION)
    assert transform.to_dict()["outputs"] == {"canonical": {"replaces": "measurement", "unit": None, "label": None}}
    assert Declaration.from_dict(transform.to_dict()).to_dict() == transform.to_dict()
    ordinary = replace(transform, outputs={"out": Output()})
    assert "replaces" not in ordinary.to_dict()["outputs"]["out"]
    # A replacement port replaces its transform's one input, and the transform is not sequential.
    with pytest.raises(ValueError, match="replaces its transform's one input"):
        replace(transform, inputs={"missing": selection("urn:raw")}).to_dict()
    with pytest.raises(ValueError, match="replaces its transform's one input"):
        replace(transform, outputs={"canonical": Replacement(of=CANONICAL_INPUT), "count": Output()}).to_dict()
    with pytest.raises(ValueError, match="cannot use sequential"):
        replace(transform, function=replace(FUNCTION, sequential=True)).to_dict()


@pytest.mark.parametrize("inputs", [
    pytest.param(["raw"], id="list-instead-of-mapping"),
    pytest.param({"": selection("urn:raw")}, id="empty-input-name"),
    pytest.param({"raw": []}, id="list-instead-of-selection"),
    pytest.param({"raw": "query"}, id="string-instead-of-selection"),
])
def test_inputs_map_labels_to_selections(inputs):
    with pytest.raises(ValueError, match="input"):
        declare("bad", inputs, {"out": Output()}, FUNCTION).to_dict()


def test_collections_and_scopes_roundtrip():
    transform = declare("pair", {"raw": selection("urn:a"), "gain": selection("urn:g")}, {"out": Output()}, FUNCTION,
              scope=TANK, collections=("raw",))
    data = transform.to_dict()
    assert [(item["input"], item["collection"]) for item in data["inputs"]] == [("raw", True), ("gain", False)]
    assert Declaration.from_dict(data).to_dict() == data
    with pytest.raises(ValueError, match="collections"):
        replace(transform, collections=("missing",)).to_dict()


def test_selection_views_roundtrip_and_default_by_selection_kind():
    transform = canonical("clean", "urn:raw", FUNCTION)
    assert transform.to_dict()["inputs"][0]["view"] is None
    measurement = transform.inputs[CANONICAL_INPUT]
    raw = replace(transform, inputs={CANONICAL_INPUT: replace(measurement, view="raw")})
    assert Declaration.from_dict(raw.to_dict()).inputs[CANONICAL_INPUT].view == "raw"
    with pytest.raises(ValueError, match="view"):
        replace(transform, inputs={CANONICAL_INPUT: replace(measurement, view="typo")}).to_dict()
    reader = declare("reader", {"turbidity": selection("urn:raw")}, {"out": Output()}, FUNCTION, scope=TANK)
    stage = Selection(output_query("clean", CANONICAL_PORT), scope="scope", upstream="clean",
                      upstream_port=CANONICAL_PORT)
    both = replace(reader, inputs={**reader.inputs, "stage": stage})
    declarations = {"clean": transform, "reader": both}
    assert replacements.input_views(declarations) == {
        ("clean", CANONICAL_INPUT): "stored", ("reader", "turbidity"): "canonical", ("reader", "stage"): "stored",
    }
    claimed = replace(transform, inputs={CANONICAL_INPUT: replace(measurement, view="canonical")})
    with pytest.raises(ValueError, match="binds the stream it selects"):
        replacements.input_views({"clean": claimed})


def test_plan_resolution_and_corrupt_cycles():
    plan = {"instances": [
        {"outputs": {"out": "urn:clean", "diagnostic": "urn:diagnostic"},
         "annotations": {"replaces": {"out": "urn:raw"}}},
        {"outputs": {"out": "urn:filled"}, "annotations": {"replaces": {"out": "urn:clean"}}},
    ]}
    refs = ["urn:raw", "urn:clean", "urn:filled", "urn:diagnostic"]
    assert list(replacements.resolve(plan, refs).values()) == ["urn:filled"] * 3 + ["urn:diagnostic"]
    assert list(replacements.resolve(plan, refs, view="raw").values()) == ["urn:raw"] * 3 + ["urn:diagnostic"]
    assert replacements.resolve(plan, refs, view="stored") == dict(zip(refs, refs))
    with pytest.raises(ValueError, match="view"):
        replacements.resolve(plan, [], view="typo")
    plan["instances"][0]["annotations"]["replaces"]["out"] = "urn:filled"
    with pytest.raises(ValueError, match="cycle"):
        replacements.resolve(plan, ["urn:filled"])


@pytest.fixture(scope="module")
def runtime(tmp_path_factory):
    root = tmp_path_factory.mktemp("replacements")
    module = root / "functions.py"
    module.write_text('''import polars as pl
import acquirium as aq

class Double(aq.CanonicalTransform):
    def calculate(self, readings, context):
        if context["parameters"].get("fail"):
            raise ValueError("broken replacement")
        return readings.select("time", pl.col("value") * 2).drop_nulls("value")

class Empty(aq.CanonicalTransform):
    def calculate(self, readings, context):
        return readings.select("time", "value").head(0)

class Passthrough(aq.CanonicalTransform):
    def calculate(self, readings, context):
        return readings.select("time", "value", "text")

class Text(aq.Transform):
    def calculate(self, inputs, context):
        frame = inputs["raw"]
        return {"out": frame["text"][0] if frame.height else None}

class Reading(aq.Transform):
    def calculate(self, inputs, context):
        frame = inputs["temperature"]
        return {"temperature": frame["value"][0] if frame.height else None}

class Celsius(aq.CanonicalTransform):
    def calculate(self, readings, context):
        return readings.select("time", (pl.col("value") - 32) * 5 / 9)
''')
    with epoch_server(root, read_batch_size=1) as server:
        yield (*server, module)


@pytest.fixture
def system(runtime, request):
    """Register a separate turbidity probe for this test on the shared server."""
    manager, http, client, module = runtime
    source = request.node.name.replace("[", "-").replace("]", "")
    point = f"urn:replacement:{source}"
    client.register_streams([dict(source_id=source, stream_name="ntu", property_uri=point,
                                  unit=NTU, quantity_kind=TURBIDITY)])
    ref = str(compute_stream_uri(source, "ntu"))
    try:
        yield manager, http, client, module, source, point, ref
    finally:
        manager.apply_transforms([])


def put(system, rows, request="data"):
    """Write turbidity readings and return the published snapshot."""
    manager, _, _, _, source, _, _ = system
    return manager.core.wait(manager.insert_timeseries_batch(source, {"ntu": rows}, request_id=request).receipt)


def values(client, ref, **kwargs):
    """Read the value column for a reference at the requested view or epoch."""
    return client.client.timeseries_df(ref, **kwargs)["value"].to_list()


def test_replacement_views_and_consumers_follow_plan_changes(system, monkeypatch):
    from acquirium.internals.internals_namespaces import S223

    manager, http, client, module, _, point, ref = system
    # Seed raw readings, then deploy two successive calculations that each double the values.
    initial_snapshot = put(system, [(0, 1.), (1_000, 2.)])
    initial = initial_snapshot.epoch
    function = captured(module, "Double")
    first = canonical("first", ref, function)
    deploy(manager, first)
    first_epoch = manager.core.engine.snapshot().epoch
    clean = output_reference("first", TANK, CANONICAL_PORT)
    second = canonical("second", clean, function)
    # Deliberately select the physical stage without upstream metadata hints.
    deploy(manager, second)
    head = output_reference("second", TANK, CANONICAL_PORT)
    # Current, raw, and stored reads expose different stages of the same measurement.
    assert values(client, point) == [4., 8.]
    assert values(client, ref, view="raw") == [1., 2.]
    assert values(client, clean, view="stored") == [2., 4.]
    assert values(client, head, view="raw") == [1., 2.]
    # Hold the head in backfill deterministically. Use the actual published
    # plan and stored rows so resolution must walk back to the first stage.
    from unittest.mock import Mock

    from acquirium import replacements

    resolve = replacements.ready_canonical

    def backfilling(snapshot, stages):
        """Report the second stage as unfinished at the read's own epoch."""
        pending = Mock(wraps=snapshot)
        pending.describe.side_effect = lambda streams: [
            {"stream": uri, "behind": {"reason": "backfilling"} if uri == head else None}
            for uri in streams
        ]
        return resolve(pending, stages)

    with monkeypatch.context() as patch:
        patch.setattr(replacements, "ready_canonical", backfilling)
        alone = client.client.timeseries_df(point, value_mode="typed")
        assert alone["uri"].to_list() == [point, point]
        assert alone["number"].to_list() == [2., 4.]
        grouped = client.client.timeseries_df_many([point, ref], value_mode="typed")
        for uri in (point, ref):
            assert grouped.filter(grouped["uri"] == uri)["number"].to_list() == [2., 4.]

    # Historical reads use the stage that was active at the requested epoch.
    assert values(client, ref, epoch=initial) == [1., 2.]
    assert values(client, ref, epoch=initial, after=manager.core.engine.snapshot(initial).applied) == [1., 2.]
    # The write published before the evaluator committed the snapshot.
    sequence = manager.core.engine.snapshot(initial).applied
    source_epoch, = manager.core.epochs_of([sequence])
    assert source_epoch < initial
    with pytest.raises(ValueError, match="precedes"):
        manager.timeseries_batch(ref, epoch=source_epoch - 1, after=sequence)
    assert values(client, ref, epoch=first_epoch) == [2., 4.]
    assert client.client.resolve_storage_keys([point, ref]) == {point: head, ref: head}
    assert client.client.resolve_storage_keys([head], view="raw") == {head: ref}
    # Extents, existence checks, and explicit view resolution agree with value reads.
    assert client.client.timeseries_info_batch([ref])[ref].row_count == 2
    assert client.client.timeseries_exists_batch([ref], view="raw") == {ref}
    resolved = client.client.stream_views([ref, clean])
    assert resolved["epoch"] == manager.core.engine.snapshot().epoch
    assert resolved["streams"] == {
        ref: {"canonical": head, "raw": ref, "unit": NTU},
        clean: {"canonical": head, "raw": ref, "unit": NTU},
    }
    assert client.client.stream_views([ref], epoch=first_epoch)["streams"][ref]["canonical"] == clean
    assert http.get("/timeseries", params={"uri": ref, "view": "typo"}).status_code == 422

    # A query reads the canonical stage, even of a measurement it names by
    # stream or transform; view("raw") reads the original readings, and
    # view("exact") the stage it names.
    tank = "urn:replacement:test-tank"
    client.insert_graph(f"<{tank}> <{S223.hasProperty}> <{point}> .", source_id="test-tank")
    query = (
        client.query().entity(uri=tank, alias="tank")
        .measurement(frm="tank", alias="matched", quantity_kind=TURBIDITY)
        .measurement(frm="tank", alias="named", stream=ref)
    )
    for view, expected in (("canonical", [4., 8.]), ("raw", [1., 2.])):
        data = (query if view == "canonical" else query.view(view)).data()
        assert data.view == view
        assert {binding.alias for binding in data.bindings} == {"matched", "named"}
        frame = data.dataframe(shape="narrow", compact=False).sort("time")
        for alias in ("matched", "named"):
            assert frame.filter(pl.col("data_alias") == alias)["value_numeric"].to_list() == expected
    stage = client.query().measurement(transform="first")
    assert stage.dataframe(shape="narrow").sort("time")["value_numeric"].to_list() == [4., 8.]
    exact = stage.view("exact").data()
    assert exact.view == "stored"
    assert exact.dataframe(shape="narrow").sort("time")["value_numeric"].to_list() == [2., 4.]
    with pytest.raises(ValueError, match="'exact'"):
        stage.view("stored")

    # A calculation matching all three stages follows the identity once.
    follower = reader(ref, clean, head)
    deploy(manager, follower)
    assert bound(manager, "reader") == [head]
    assert active(manager.transforms.inspect("reader"))[0]["inputs"]["turbidity"]["status"] == "bound"
    out = output_reference("reader", TANK, "mean")
    assert values(client, out) == [4., 8.]

    # The iterator captures both the resolved head and its epoch before deployment.
    pages = manager.timeseries_batch(ref, batch_size=1)
    first_page = next(pages)
    remove(manager, "second")
    assert first_page["value"].to_pylist() == [4.]
    assert [v for page in pages for v in page["value"].to_pylist()] == [8.]
    assert values(client, ref) == [2., 4.]
    assert bound(manager, "reader") == [clean]
    assert values(client, out) == [2., 4.]
    deploy(manager, second)
    assert bound(manager, "reader") == [head]
    assert values(client, out) == [4., 8.]
    # The first stage is still required by the second stage's physical input.
    with pytest.raises(ValueError, match="removed output"):
        remove(manager, "first")
    # Rebinding the consumer and removing the old stage can be one reload.
    old_version = active(manager.transforms.inspect("second"))[0]["version"]
    manager.apply_transforms([canonical("second", ref, function), follower])
    assert active(manager.transforms.inspect("second"))[0]["version"] != old_version
    assert values(client, ref) == [2., 4.]
    assert bound(manager, "reader") == [head]
    assert values(client, out) == [2., 4.]

    # An explicit raw view binds the original samples.
    deploy(manager, reader(ref, head, view="raw"))
    assert bound(manager, "reader") == [ref]
    assert values(client, out) == [1., 2.]
    with pytest.raises(NotFound, match="not published"):
        manager.resolve_storage_keys([ref], epoch=manager.core.engine.snapshot().epoch + 1)


def reader(*refs, view=None):
    """An ordinary transform whose one query matches several stages of one identity."""
    rows = " ".join(f"<{ref}>" for ref in refs)
    query = f"SELECT ?stream ?scope WHERE {{ VALUES ?stream {{ {rows} }} BIND(<{TANK}> AS ?scope) }}"
    return declare("reader", {"turbidity": Selection(query, scope="scope", view=view)},
               {"mean": Output()}, captured(transform_calculations.__file__, "Mean"), scope=TANK)


def deploy(manager, transform):
    """Install one declaration beside the installed ones and return its inspection."""
    (state,) = transform_helpers.deploy(manager, transform)
    return state


def bound(manager, name):
    """The physical stream references the published plan binds to a transform."""
    return [item["stream"] for item in manager.core.engine.snapshot().plan()["bindings"]
            if item["template"] == name]


def test_competing_claims_metadata_and_instance_cardinality(system):
    manager, _, _, module, _, _, ref = system
    transform = canonical("first", ref, captured(module, "Double"))
    deploy(manager, transform)
    before = manager.core.engine.snapshot().plan()

    def streams(*refs):
        rows = " ".join(f"<{item}>" for item in refs)
        return Selection(f"SELECT ?stream ?scope WHERE {{ VALUES ?stream {{ {rows} }} BIND(<{TANK}> AS ?scope) }}",
                         scope="scope")

    # All of these declarations are rejected without disturbing the published plan.
    with pytest.raises(ValueError, match="competing replacements"):
        deploy(manager, replace(transform, name="sibling"))
    with pytest.raises(ValueError, match="not compatible with its input's unit"):
        deploy(manager, replace(transform, outputs={CANONICAL_PORT: Replacement(of=CANONICAL_INPUT, unit=DEG_C)}))
    with pytest.raises(ValueError, match="exactly one"):
        deploy(manager, replace(transform, inputs={CANONICAL_INPUT: streams(ref, "urn:another")}))
    assert manager.core.engine.snapshot().plan() == before
    # Repeated identical query rows still identify one physical input.
    deploy(manager, replace(transform, inputs={CANONICAL_INPUT: streams(ref, ref)}))
    from rdflib import URIRef
    deploy(manager, replace(transform, outputs={CANONICAL_PORT: Replacement(of=CANONICAL_INPUT, unit=URIRef(NTU))}))


def test_replacements_inherit_metadata_and_may_change_to_a_compatible_unit(system, tmp_path, monkeypatch):
    from unittest.mock import Mock

    from acquirium.internals.internals_namespaces import HAS_QUANTITY_KIND, HAS_UNIT
    from rdflib import URIRef

    manager, _, client, _, source, _, _ = system
    snapshot = Mock(wraps=client.client.engine_snapshot)
    monkeypatch.setattr(client.client, "engine_snapshot", snapshot)
    point = f"urn:replacement:{source}:temperature"
    client.register_streams([dict(source_id=source, stream_name="temperature", property_uri=point,
                                  unit=DEG_F, quantity_kind="http://qudt.org/vocab/quantitykind/Temperature")])
    ref = str(compute_stream_uri(source, "temperature"))
    manager.core.wait(manager.insert_timeseries_batch(source, {"temperature": [(0, 68.), (1_000, 212.)]}, request_id="temperature").receipt)
    before = client.query().measurement(alias="t", uri=point).data()
    module = system[3]
    to_celsius = canonical("celsius", ref, captured(module, "Celsius"), unit=DEG_C)
    deploy(manager, to_celsius)
    clean = output_reference("celsius", TANK, CANONICAL_PORT)
    graph = manager.graph_store.data_graph("derived:celsius")
    assert (URIRef(f"{clean}__point"), HAS_UNIT, URIRef(DEG_C)) in graph
    assert (URIRef(f"{clean}__point"), HAS_QUANTITY_KIND,
            URIRef("http://qudt.org/vocab/quantitykind/Temperature")) in graph
    # The replacement is not a property of its scope.
    assert not list(graph.triples((URIRef(TANK), None, None)))
    # A normal read returns the final stage, in its unit.
    assert values(client, point) == pytest.approx([20., 100.])
    data = client.query().measurement(alias="t", uri=point).data()
    assert data.bindings[0].property_unit == DEG_C
    assert data.bindings[0].stream_unit == DEG_C
    assert data["t"]["value"].to_list() == pytest.approx([20., 100.])
    # An already-resolved object retains the pre-deployment snapshot.
    assert before.units() == {"t": [DEG_F]}
    assert before["t"]["value"].to_list() == [68., 212.]
    # Even when only the replacement matches, raw values use the base unit.
    raw = client.query().measurement(alias="t", uri=f"{clean}__point").data(view="raw")
    assert raw.units() == {"t": [DEG_F]}
    assert raw["t"]["value"].to_list() == [68., 212.]
    snapshot.assert_not_called()
    # A consumer that selected the Fahrenheit stream converts from the stage it binds.
    consumer = declare("fahrenheit", {"temperature": selection(ref, unit=DEG_F, target_unit=DEG_F)},
                   {"temperature": Output(unit=DEG_F)}, captured(module, "Reading"), scope=TANK)
    deploy(manager, consumer)
    assert bound(manager, "fahrenheit") == [clean]
    assert values(client, output_reference("fahrenheit", TANK, "temperature")) == (
        pytest.approx([68., 212.]))
    # A later stage inherits the changed unit, and may not change it to an incompatible one.
    second = canonical("second", clean, captured(module, "Celsius"), unit=NTU)
    with pytest.raises(ValueError, match="not compatible"):
        deploy(manager, second)
    assert replacements.units(manager.core.engine.snapshot().plan()) == {clean: DEG_C}


@pytest.mark.parametrize("edit", ["insert_graph", "sparql_update"])
def test_committed_graph_edit_reports_app_failure_and_can_recover(system, edit):
    manager, _, client, module, source, _, ref = system
    put(system, [(0, 2.)])
    deploy(manager, canonical("clean", ref, captured(module, "Double"), unit=NTU))
    plan = manager.core.engine.snapshot().plan()
    graph = manager.graph_store.data_graph(source).serialize(format="nt")

    # The RDF write commits even though the installed canonical cannot use its new unit.
    if edit == "insert_graph":
        result = client.insert_graph(graph.replace(NTU, DEG_C), source_id=source)
    else:
        unit = "http://qudt.org/schema/qudt/hasUnit"
        result = client.sparql_update(
            f"DELETE {{ ?s <{unit}> <{NTU}> }} INSERT {{ ?s <{unit}> <{DEG_C}> }} "
            f"WHERE {{ ?s <{unit}> <{NTU}> }}",
            source_id=source,
        )
    assert result["ok"] is True
    assert "not compatible" in result["transform_reconciliation_error"]
    assert DEG_C in manager.graph_store.data_graph(source).serialize(format="nt")

    # Startup can adopt the previous published plan, and a later graph edit repairs it.
    manager.recover_transforms()
    assert manager.core.engine.snapshot().plan() == plan
    assert "not compatible" in client.inspect_transform("clean")["transform"]["error"]
    assert "transform_reconciliation_error" not in client.insert_graph(graph, source_id=source)
    assert client.inspect_transform("clean")["transform"]["error"] is None


def test_failed_new_head_stale_values_and_successful_empty_result(system):
    manager, _, client, module, _, _, ref = system
    put(system, [(0, 1.)])
    transform = canonical("clean", ref, captured(module, "Double"))
    broken = replace(transform, parameters={"fail": True})
    # A head that has never completed has no current value. Raw reads still work.
    assert deploy(manager, broken)["status"] == "failed"
    assert values(client, ref) == []
    assert values(client, ref, view="raw") == [1.]
    assert client.client.timeseries_exists_batch([ref]) == set()
    assert client.client.timeseries_exists_batch([ref], view="raw") == {ref}
    deploy(manager, transform)
    assert values(client, ref) == [2.]
    # After a successful calculation, a later failure leaves the last completed value visible.
    assert deploy(manager, broken)["stale"] is True
    retry = put(system, [(0, 3.)], "new-raw")
    # A correction at the failed window schedules a new build. The live
    # snapshot falls back to raw until that build records its own failure.
    assert values(client, ref, epoch=retry.epoch) == [3.]
    failed = manager.core.wait_for(retry.applied, built=True)
    assert manager.transforms.inspect("clean")["status"] == "failed"
    assert values(client, ref, epoch=failed.epoch) == [2.]
    assert values(client, ref, view="raw") == [3.]
    # A successful empty calculation retracts the stale output.
    empty = replace(transform, function=captured(module, "Empty"))
    assert deploy(manager, empty)["status"] == "active"
    assert values(client, ref) == []
    assert client.client.timeseries_info_batch([ref])[ref].row_count == 0


def test_whole_series_cleaner_corrections_and_deletions(system):
    from examples.turbidity import calculations

    manager, _, client, _, source, _, ref = system
    transform = canonical(
        "minute-clean", ref, captured(calculations.__file__, "TurbidityClean"),
        window=Rolling(lookback="2m", step="1m", lookahead="2m"),
        parameters={"threshold": 1.0},
    )
    put(system, [(0, .2), (30_000_000_000, .4), (2 * MINUTE, .6)])
    deploy(manager, transform)
    assert values(client, ref) == pytest.approx([.3, .45, .6])
    # A late correction changes the nearby smoothed values. Deleting their
    # source readings retracts those outputs while leaving the last minute.
    put(system, [(30_000_000_000, .6)], "correction")
    assert values(client, ref) == pytest.approx([.4, .5, .6])
    manager.core.wait(manager.delete_timeseries(source, "ntu", [0, 30_000_000_000], request_id="deleted").receipt)
    assert values(client, ref) == [.6]
    manager.core.wait(manager.core.clear(source, "all-deleted", [ref]))
    assert values(client, ref) == []


@pytest.mark.parametrize("kind, function", [
    ("canonical", "Passthrough"), ("transform", "Text"),
])
def test_removed_text_output_keeps_its_historical_read_kind(system, kind, function):
    manager, _, client, module, source, _, _ = system
    client.register_streams([dict(source_id=source, stream_name="state", value_kind="text")])
    ref = str(compute_stream_uri(source, "state"))
    manager.core.wait(manager.insert_timeseries_batch(source, {"state": [(0, "running")]}, request_id="state").receipt)
    if kind == "canonical":
        transform = canonical("state-clean", ref, captured(module, function))
    else:
        transform = declare("state-clean", {"raw": selection(ref)}, {"out": Output(value_kind="text")},
                  captured(module, function), scope=TANK)
    deploy(manager, transform)
    epoch = manager.core.engine.snapshot().epoch
    stage = output_reference(transform.name, TANK, next(iter(transform.outputs)))
    assert values(client, stage, view="stored") == ["running"]
    # An old epoch still knows that the removed stage published text.
    remove(manager, transform.name)
    assert values(client, stage, epoch=epoch, view="stored") == ["running"]


@pytest.mark.parametrize("window", [
    Rolling(lookback="1us", step="1us", lookahead="1us"), FixedBucket("1us"),
], ids=["rolling", "fixed"])
def test_replacement_windows_keep_one_value_per_output_time(system, window):
    manager, _, client, module, source, _, ref = system
    transform = canonical("window-clean", ref, captured(module, "Double"), window=window)
    put(system, [(0, 1.), (1_000, 2.), (2_000, 3.)])
    assert deploy(manager, transform)["status"] == "active"
    assert values(client, ref) == [2., 4., 6.]
    # A correction recalculates only the windows that read it.
    put(system, [(1_000, 5.)], "corrected")
    assert values(client, ref) == [2., 10., 6.]


def test_ready_canonical_falls_back_while_backfilling_without_hiding_failures():
    from unittest.mock import Mock
    from acquirium.replacements import ready_canonical

    plan = {
        "instances": [
            {"outputs": {"canonical": "s1"}, "annotations": {"replaces": {"canonical": "raw1"}}},
            {"outputs": {"canonical": "s2"}, "annotations": {"replaces": {"canonical": "s1"}}},
            {"outputs": {"canonical": "s_bad"}, "annotations": {"replaces": {"canonical": "raw_bad"}}},
            {"outputs": {"canonical": "s_ok"}, "annotations": {"replaces": {"canonical": "raw_ok"}}},
        ],
    }
    behind_map = {
        "s2": {"reflects": 1, "reason": "backfilling"},
        "s1": None,
        "s_bad": {"reflects": 1, "reason": "failed", "message": "boom"},
        "s_ok": None,
    }
    snap = Mock()
    snap.plan.return_value = plan
    snap.describe.side_effect = lambda streams: [{"stream": s, "behind": behind_map.get(s)} for s in streams]

    stages = {"raw1": "s2", "raw_bad": "s_bad", "raw_ok": "s_ok", "plain": "plain"}
    resolved = ready_canonical(snap, stages)
    # s2 is backfilling -> falls back to ready intermediate s1; s_bad stays s_bad; s_ok stays s_ok.
    assert resolved == {"raw1": "s1", "raw_bad": "s_bad", "raw_ok": "s_ok", "plain": "plain"}

    behind_map["s2"] = {"reflects": 1, "reason": "activating"}
    assert ready_canonical(snap, stages)["raw1"] == "s1"
    behind_map["s2"] = {"reflects": 1, "reason": "backfilling"}

    # When both s2 and s1 are backfilling, falls all the way back to raw1.
    behind_map["s1"] = {"reflects": 1, "reason": "backfilling"}
    assert ready_canonical(snap, stages)["raw1"] == "raw1"

    # When s2 is held by backfilling s1, falls back to raw1; when held by a failed s1, stays on s2.
    behind_map["s2"] = {"reflects": 1, "reason": "held", "by": [("t1", "k1")]}
    assert ready_canonical(snap, stages)["raw1"] == "raw1"
    behind_map["s1"] = {"reflects": 1, "reason": "failed", "message": "boom"}
    assert ready_canonical(snap, stages)["raw1"] == "s2"

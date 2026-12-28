"""aq.Transform and aq.CanonicalTransform end to end: scopes, inputs, frames, and installation."""
from dataclasses import replace
import importlib.util
import sys

import pytest

import acquirium as aq
from acquirium.views import deployment_preview
from acquirium.transforms import AmbiguousInputs, Declaration, output_reference
from acquirium.internals.models import compute_stream_uri
from tests.epoch_helpers import epoch_server
from tests.transform_helpers import active

NTU = "http://qudt.org/vocab/unit/NTU"
MILLI_NTU = "http://qudt.org/vocab/unit/MilliNTU"
TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"
TEMPERATURE = "http://qudt.org/vocab/quantitykind/Temperature"
DEG_C = "http://qudt.org/vocab/unit/DEG_C"
DEG_F = "http://qudt.org/vocab/unit/DEG_F"
S223 = "http://data.ashrae.org/standard223#"
T = "urn:transforms-api#"
MINUTE = 60_000_000_000

CLASSES = '''import polars as pl

import acquirium as aq


class Mean(aq.Transform):
    inputs = ("turbidity",)
    outputs = {"mean": aq.Output()}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        return {"mean": inputs["turbidity"]["value"].mean()}


class Worst(aq.Transform):
    collection_inputs = ("turbidity",)
    outputs = {"value": aq.Output(), "tank": aq.Output(value_kind="text")}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        rows = inputs["turbidity"].drop_nulls("value").sort("value", descending=True)
        if rows.is_empty():
            return {"value": None, "tank": None}
        return {"value": rows["value"][0], "tank": rows["tank"][0]}


class CollectionMean(aq.Transform):
    collection_inputs = ("turbidity",)
    outputs = {"mean": aq.Output()}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        return {"mean": inputs["turbidity"]["value"].mean()}


class Describe(aq.Transform):
    inputs = ("turbidity",)
    outputs = {"scope": aq.Output(value_kind="text"), "scaled": aq.Output()}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        assert set(context) == {"output_time", "window_start", "window_end", "scope", "parameters"}
        parameters = context["parameters"]
        return {"scope": context["scope"] + " " + parameters["label"],
                "scaled": inputs["turbidity"]["value"].mean() * parameters["scale"]}


class Columns(aq.Transform):
    inputs = ("turbidity", "shared")
    outputs = {"columns": aq.Output(value_kind="text")}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        return {"columns": ";".join(",".join(frame.columns) for _, frame in sorted(inputs.items()))}


class Double(aq.CanonicalTransform):
    window = aq.Pointwise()

    def calculate(self, readings, context):
        return readings.select("time", pl.col("value") * 2)


class PlusOne(aq.CanonicalTransform):
    window = aq.Pointwise()

    def calculate(self, readings, context):
        return readings.select("time", pl.col("value") + 1)


class Running(aq.Transform):
    inputs = ("turbidity",)
    outputs = {"total": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context, previous):
        return {"total": previous.value("total", 0.0) + inputs["turbidity"]["value"].sum()}


class Count(aq.Transform):
    inputs = ("turbidity",)
    outputs = {"count": aq.Output()}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        return {"count": inputs["turbidity"].height}


class NoPorts(aq.Transform):
    inputs = ("turbidity",)
    outputs = {"mean": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        return {}


class Bad(aq.Transform):
    inputs = ("turbidity",)
    outputs = {"mean": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs):
        return {}


if __name__ == "__main__":
    raise SystemExit("deploy code; never runs on the worker")
'''


def populate(manager, client):
    """Three tanks, two with a turbidity point and readings at 0 and one minute."""
    client.insert_graph(f"""
        <{T}plant> a <{T}Plant> ; <{T}contains> <{T}tank1>, <{T}tank2> .
        <{T}tank1> a <{T}Tank> ; <{S223}hasProperty> <{T}p1> .
        <{T}tank2> a <{T}Tank> ; <{S223}hasProperty> <{T}p2> .
        <{T}tank3> a <{T}Tank> .
    """, source_id="transforms-api")
    client.register_streams([
        dict(source_id="transforms-api", stream_name="t1", property_uri=f"{T}p1", unit=NTU, quantity_kind=TURBIDITY),
        dict(source_id="transforms-api", stream_name="t2", property_uri=f"{T}p2", unit=NTU, quantity_kind=TURBIDITY),
    ])
    for name, rows in (("t1", [(0, 1.0), (MINUTE, 3.0)]), ("t2", [(0, 5.0), (MINUTE, 7.0)])):
        manager.core.wait(manager.insert_timeseries_batch("transforms-api", {name: rows}).receipt)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    root = tmp_path_factory.mktemp("transforms-api")
    path = root / "transforms_api_classes.py"
    path.write_text(CLASSES)
    spec = importlib.util.spec_from_file_location("transforms_api_classes", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["transforms_api_classes"] = module
    spec.loader.exec_module(module)
    with epoch_server(root / "data", read_batch_size=1) as (manager, http, client):
        populate(manager, client)
        try:
            yield manager, client, module
        finally:
            sys.modules.pop("transforms_api_classes", None)


@pytest.fixture
def system(server):
    manager, client, module = server
    try:
        yield manager, client, module
    finally:
        manager.apply_transforms([])


def install(manager, *transforms):
    """Install exactly ``transforms``, as a reload of a configuration listing them does."""
    return manager.apply_transforms(list(transforms))["transforms"]


REF1, REF2 = str(compute_stream_uri("transforms-api", "t1")), str(compute_stream_uri("transforms-api", "t2"))


def tanks(client):
    return client.query().entity(f"{T}Tank", alias="tank")


def turbidity(query):
    return query.measurement(alias="turbidity", quantity_kind=TURBIDITY)


def plant(client):
    return (client.query().entity(f"{T}Plant", alias="plant")
            .related(f"{T}Tank", alias="tank", via=f"{T}contains"))


def values(client, ref, **options):
    return client.client.timeseries_df(ref, **options)["value"].to_list()


def text(client, ref):
    return client.client.timeseries_df(ref, value_mode="text")["value"].to_list()


def instances(report):
    return {item["scope"]: item["status"] for item in report["instances"]}


def test_for_each_entity_scopes_one_instance_per_entity_and_attaches_outputs(system):
    manager, client, module = system
    transform = module.Mean(name="tank-mean", for_each=tanks(client), inputs={"turbidity": turbidity(tanks(client))})
    (result,) = install(manager, transform)
    # Tank 3 has no turbidity sensor: it is enumerated, and waits.
    assert instances(result) == {f"{T}tank1": "active", f"{T}tank2": "active", f"{T}tank3": "waiting"}
    assert result["warnings"] == [f"{T}tank3: input 'turbidity' matches no streams"]
    assert values(client, output_reference("tank-mean", f"{T}tank1", "mean")) == [2.0]
    assert values(client, output_reference("tank-mean", f"{T}tank2", "mean")) == [6.0]
    found = client.query().entity(uri=f"{T}tank2", alias="tank").measurement(transform="tank-mean", port="mean")
    assert found.dataframe(shape="narrow")["value_numeric"].to_list() == [6.0]


def test_a_collection_frame_has_a_column_per_query_alias(system):
    manager, client, module = system
    transform = module.Worst(name="plant-worst", for_each=plant(client).refocus("plant"),
                       inputs={"turbidity": turbidity(plant(client))})
    install(manager, transform)
    assert values(client, output_reference("plant-worst", f"{T}plant", "value")) == [5.0, 7.0]
    assert text(client, output_reference("plant-worst", f"{T}plant", "tank")) == [f"{T}tank2"] * 2


def test_an_unscoped_app_has_one_instance_and_a_collection_rolls_up_everything(system):
    manager, client, module = system
    everything = module.CollectionMean(name="everything", inputs={"turbidity": turbidity(tanks(client))})
    (result,) = install(manager, everything)
    assert instances(result) == {"everything": "active"}
    assert values(client, output_reference("everything", "everything", "mean")) == [4.0]


def test_an_ordinary_input_matching_several_streams_is_refused(system):
    manager, client, module = system
    transform = module.Mean(name="ambiguous", inputs={"turbidity": turbidity(tanks(client))})
    with pytest.raises(AmbiguousInputs, match=f"input 'turbidity' matches several measurements: {T}p1, {T}p2"):
        install(manager, transform)
    assert manager.transforms.list() == []
    (report,) = client.preview(transform)
    assert instances(report) == {"ambiguous": "ambiguous"}


def test_ordinary_frames_have_exactly_four_columns_and_named_streams_are_shared(system):
    manager, client, module = system
    transform = module.Columns(name="columns", for_each=tanks(client), inputs={
        "turbidity": turbidity(tanks(client)), "shared": client.stream(uri=REF2),
    })
    (result,) = install(manager, transform)
    for tank in ("tank1", "tank2"):
        assert text(client, output_reference("columns", f"{T}{tank}", "columns")) == [
            "time,value,text,stream;time,value,text,stream"]
    # The shared stream alone does not make tank 3 ready.
    tank3 = next(item for item in result["instances"] if item["scope"] == f"{T}tank3")
    assert tank3["status"] == "waiting"
    assert tank3["inputs"]["shared"]["status"] == "bound" and tank3["inputs"]["turbidity"]["status"] == "waiting"


def test_measurement_scopes_are_found_from_their_point(system):
    manager, client, module = system
    measurements = turbidity(tanks(client))
    counts = module.Count(name="counts", for_each=measurements, inputs={"turbidity": measurements})
    install(manager, counts)
    # A measurement chained from the turbidity point finds the output scoped by it.
    found = (client.query().entity(uri=f"{T}tank1", alias="tank").measurement(alias="turbidity")
             .measurement(frm="turbidity", alias="count", transform="counts", port="count"))
    assert found.drop("turbidity").dataframe(shape="narrow")["value_numeric"].to_list() == [2.0]
    # Another transform pairs with each count instance through its output.
    total = module.Count(name="count-total", for_each=measurements, inputs={"turbidity": counts.output("count")})
    install(manager, counts, total)
    assert values(client, output_reference("count-total", f"{T}p1", "count")) == [1.0]


def test_scoped_outputs_cannot_feed_an_unscoped_transform(system):
    manager, client, module = system
    measurements = turbidity(tanks(client))
    counts = module.Count(name="counts", for_each=measurements, inputs={"turbidity": measurements})
    total = module.Count(name="total", inputs={"turbidity": counts.output("count")})
    # The server checks how scopes pair, since only it sees both transforms.
    with pytest.raises(ValueError, match="no for_each.*collection input"):
        install(manager, counts, total)


def test_scope_parameters_override_defaults_and_repair_only_the_changed_scope(system):
    manager, client, module = system
    scope = tanks(client)
    tank1, tank2 = f"{T}tank1", f"{T}tank2"

    def describe(tank2_scale, *, scale=2):
        return module.Describe(name="describe", for_each=scope, inputs={"turbidity": turbidity(scope)},
                               parameters={"label": "default", "scale": scale},
                               scope_parameters={tank2: {"label": "second", "scale": tank2_scale}})

    with pytest.raises(ValueError, match="must be JSON"):
        describe(3, scale=float("nan")).to_dict()

    (before,) = install(manager, describe(3))
    assert {item["scope"]: item["parameters"]["scale"] for item in active(before)} == {tank1: 2, tank2: 3}
    assert text(client, output_reference("describe", tank1, "scope")) == [f"{tank1} default"]
    assert text(client, output_reference("describe", tank2, "scope")) == [f"{tank2} second"]
    assert values(client, output_reference("describe", tank1, "scaled")) == [4.0]
    assert values(client, output_reference("describe", tank2, "scaled")) == [18.0]

    (after,) = install(manager, describe(4))
    old_versions = {item["scope"]: item["version"] for item in active(before)}
    new_versions = {item["scope"]: item["version"] for item in active(after)}
    assert new_versions[tank1] == old_versions[tank1]
    assert new_versions[tank2] != old_versions[tank2]
    assert values(client, output_reference("describe", tank1, "scaled")) == [4.0]
    assert values(client, output_reference("describe", tank2, "scaled")) == [24.0]


def test_canonical_stages_replace_reads_and_inputs(system):
    manager, client, module = system
    doubled = module.Double(name="doubled", measurement=turbidity(tanks(client)))
    shifted = module.PlusOne(name="shifted", measurement=doubled.output())
    mean = module.Mean(name="canonical-mean", for_each=tanks(client), inputs={"turbidity": turbidity(tanks(client))})
    before = client.client.engine_snapshot()["epoch"]
    install(manager, mean, shifted, doubled)

    # A point and its reference share one stage. Both labels must follow the
    # requested epoch, even after the canonical chain changes.
    point = f"{T}p1"
    for epoch, expected in [(before, [1., 3.]), (client.client.engine_snapshot()["epoch"], [3., 7.])]:
        options = dict(epoch=epoch, value_mode="typed")
        grouped = client.client.timeseries_df_many([point, REF1, REF2, point], **options)
        for uri in (point, REF1):
            alone = client.client.timeseries_df(uri, **options)
            assert alone["uri"].to_list() == [uri, uri]
            assert alone["number"].to_list() == expected
            assert grouped.filter(grouped["uri"] == uri).equals(alone)
    assert values(client, REF1) == [3.0, 7.0]
    assert values(client, REF1, view="raw") == [1.0, 3.0]
    assert turbidity(tanks(client)).view("raw").dataframe(shape="narrow")["value_numeric"].sort().to_list() == [1, 3, 5, 7]
    middle = client.query().measurement(transform="doubled").view("raw").dataframe(shape="narrow")["value_numeric"]
    assert middle.sort().to_list() == [1.0, 3.0, 5.0, 7.0]
    assert values(client, output_reference("canonical-mean", f"{T}tank1", "mean")) == [5.0]
    with pytest.raises(Exception, match="doubled"):
        install(manager, mean, shifted)
    install(manager, mean)
    assert values(client, REF1) == [1.0, 3.0]


def test_queries_naming_an_app_follow_its_canonical_unless_exact(system):
    manager, client, module = system
    mean = module.Mean(name="tank-mean", for_each=tanks(client), inputs={"turbidity": turbidity(tanks(client))})
    means = tanks(client).measurement(alias="mean", transform="tank-mean", port="mean")
    cleaned = module.Double(name="mean-doubled", measurement=means)
    followed = module.Count(name="followed", for_each=tanks(client), inputs={"turbidity": means})
    pinned = module.Mean(name="pinned", for_each=tanks(client), inputs={"turbidity": mean.output("mean")})
    reader = module.Mean(name="reader", for_each=tanks(client), inputs={"turbidity": means})
    exact = module.Mean(name="exact", for_each=tanks(client), inputs={"turbidity": means.view("exact")})
    install(manager, mean, cleaned, followed, pinned, reader, exact)
    proposed = module.Mean(name="tank-mean", for_each=tanks(client), inputs={"turbidity": client.stream(uri=REF2)})
    preview = client.preview(proposed)
    assert [report["name"] for report in preview] == ["tank-mean"]
    assert "pinned" in {report["name"] for report in preview.reports}
    assert "potentially affected downstream" in str(preview)
    # A canonical on top of tank-mean reaches a reader that names the transform;
    # output() and view("exact") keep reading tank-mean's own stage.
    assert values(client, output_reference("reader", f"{T}tank1", "mean")) == [4.0]
    assert values(client, output_reference("pinned", f"{T}tank1", "mean")) == [2.0]
    assert values(client, output_reference("exact", f"{T}tank1", "mean")) == [2.0]
    inspection = client.inspect_transform("reader")["transform"]
    (bound,) = next(item for item in inspection["instances"] if item["scope"] == f"{T}tank1")["inputs"]["turbidity"]["matches"]
    assert bound["selected"] == output_reference("tank-mean", f"{T}tank1", "mean")
    assert bound["stream"] == output_reference("mean-doubled", f"{bound['selected']}__point", "canonical")
    # A client query reads the same way.
    named = client.query().entity(uri=f"{T}tank1", alias="tank").measurement(transform="tank-mean", port="mean")
    assert named.dataframe(shape="narrow")["value_numeric"].to_list() == [4.0]
    assert named.view("exact").dataframe(shape="narrow")["value_numeric"].to_list() == [2.0]


def test_canonical_units_convert_before_the_calculation(system):
    manager, client, module = system
    client.register_streams([dict(source_id="transforms-api", stream_name="temp", property_uri=f"{T}temp",
                                  unit=DEG_C, quantity_kind=TEMPERATURE)])
    client.insert_graph(f"<{T}heater> a <{T}Heater> ; <{S223}hasProperty> <{T}temp> .", source_id="transforms-api-heater")
    manager.core.wait(manager.insert_timeseries_batch("transforms-api", {"temp": [(0, 100.0)]}).receipt)
    temperature = client.query().entity(f"{T}Heater", alias="heater").measurement(alias="temperature")
    install(manager, module.PlusOne(name="fahrenheit", measurement=temperature, unit=DEG_F))
    ref = str(compute_stream_uri("transforms-api", "temp"))
    assert values(client, ref) == [pytest.approx(213.0)]
    assert values(client, ref, view="raw") == [100.0]
    assert client.client.stream_views([ref])["streams"][ref]["unit"] == DEG_F


def test_sequential_calculations_take_previous(system):
    manager, client, module = system
    transform = module.Running(name="running", for_each=tanks(client), inputs={"turbidity": turbidity(tanks(client))})
    assert transform.to_dict()["function"]["sequential"] is True
    install(manager, transform)
    assert values(client, output_reference("running", f"{T}tank1", "total")) == [1.0, 4.0]


def test_preview_reports_bindings_and_repair_work_without_installing(system):
    manager, client, module = system
    scope = tanks(client)
    query = turbidity(scope)
    transform = module.Mean(name="preview", for_each=scope, inputs={"turbidity": query})

    def tank1(report):
        return next(item for item in report["instances"] if item["scope"] == f"{T}tank1")

    preview = client.preview(transform)
    (report,) = preview
    assert "Deployment preview" in str(preview)
    assert report["warnings"][0] in str(preview)
    assert report["dry_run"] and report["within_limits"]
    assert report["warnings"] == [f"{T}tank3: input 'turbidity' matches no streams"]
    assert instances(report) == {f"{T}tank1": "ready", f"{T}tank2": "ready", f"{T}tank3": "waiting"}
    (match,) = tank1(report)["inputs"]["turbidity"]["matches"]
    assert match["stream"] == REF1 and match["point"] == f"{T}p1"
    assert match["aliases"] == {"tank": f"{T}tank1", "turbidity": f"{T}p1"}
    work = tank1(report)["work"]
    assert (work["windows"], work["input_rows"], work["output_rows"]) == (1, 2, 0)
    assert [change["change"] for change in report["changes"]] == ["added"] * 3
    assert client.list_transforms() == {}
    assert not list(manager.graph_store.data_graph("derived:preview"))

    install(manager, transform)
    (same,) = client.preview(transform)
    work = tank1(same)["work"]
    assert work["windows"] == work["output_rows"] == 0

    (redefined,) = client.preview(module.Count(name="preview", for_each=scope, inputs={"turbidity": query}))
    work = tank1(redefined)["work"]
    assert (work["windows"], work["input_rows"], work["output_rows"]) == (1, 2, 1)

    moved = module.Mean(name="preview", for_each=scope, inputs={"turbidity": client.stream(uri=REF2)})
    (report,) = client.preview(moved)
    messages = sorted(change["message"] for change in report["changes"])
    assert messages[0] == (f"{T}tank1 / turbidity: {T}p1 → {REF2}. "
                           "This change applies to all stored readings and may revise past results.")


def test_mixed_units_in_one_collection_fail_at_install(system):
    manager, client, module = system
    client.register_streams([
        dict(source_id="transforms-api", stream_name="b1", property_uri=f"{T}b1", unit=NTU, quantity_kind=TURBIDITY),
        dict(source_id="transforms-api", stream_name="b2", property_uri=f"{T}b2", unit=MILLI_NTU, quantity_kind=TURBIDITY),
    ])
    client.insert_graph(f"<{T}basin> a <{T}Basin> ; <{S223}hasProperty> <{T}b1>, <{T}b2> .", source_id="transforms-api-basin")
    basin = client.query().entity(f"{T}Basin", alias="basin")
    transform = module.CollectionMean(name="mixed", for_each=basin, inputs={"turbidity": basin.measurement(alias="turbidity")})
    with pytest.raises(Exception, match="different units.*MilliNTU.*aq.CanonicalTransform"):
        install(manager, transform)


def test_declarations_check_their_class_and_bindings(system):
    manager, client, module = system
    query = turbidity(tanks(client))
    with pytest.raises(TypeError, match="subclass aq.Transform"):
        aq.Transform(name="bare", inputs={})
    with pytest.raises(ValueError, match="missing \\['turbidity'\\]"):
        module.Mean(name="bad", inputs={})
    with pytest.raises(ValueError, match="no alias 'pump'.*'tank', 'turbidity'"):
        module.Mean(name="bad", for_each=client.query().entity(f"{T}Tank", alias="pump"),
                    inputs={"turbidity": query}).to_dict()
    with pytest.raises(ValueError, match="exactly one measurement"):
        module.Mean(name="bad", for_each=tanks(client), inputs={"turbidity": tanks(client)}).to_dict()
    with pytest.raises(ValueError, match=r"\(self, inputs, context, previous\)"):
        module.Bad(name="bad", inputs={"turbidity": query}).to_dict()
    transform = module.NoPorts(name="bad", for_each=tanks(client), inputs={"turbidity": query})
    install(manager, transform)
    assert "every declared output" in (client.inspect_transform("bad")["transform"]["error"] or "")


def test_activity_bounds_select_windows_per_scope_and_show_in_inspection(system):
    manager, client, module = system
    scope = tanks(client)
    tank1, tank2 = f"{T}tank1", f"{T}tank2"

    def running(**bounds):
        return module.Running(name="bounded", for_each=scope, inputs={"turbidity": turbidity(scope)}, **bounds)

    def totals():
        return {tank: values(client, output_reference("bounded", tank, "total")) for tank in (tank1, tank2)}

    install(manager, running())
    assert totals() == {tank1: [1.0, 4.0], tank2: [5.0, 12.0]}

    # From one minute on, each total starts again from no previous value;
    # tank 2 overrides the end, so only its first reading counts.
    bounded = running(active_from="1970-01-01T00:01:00Z", scope_active={tank2: {"active_from": None,
                                                                                 "active_until": MINUTE}})
    (preview,) = client.preview(bounded)
    changes = {change["scope"]: change for change in preview["changes"] if change["change"] == "active"}
    assert changes[tank1]["after"] == [MINUTE, None] and changes[tank2]["after"] == [None, MINUTE]
    tank1_work = next(item for item in preview["instances"] if item["scope"] == tank1)["work"]
    assert tank1_work["change"] == "rebound" and tank1_work["output_rows"] >= 1
    # Each instance says why it changes, with the old and new bound, and
    # where its output is retracted apart from where it is recalculated.
    work = {item["scope"]: item for item in preview["instances"] if "work" in item}
    assert work[tank1]["changes"] == {"active_from": [None, MINUTE]}
    assert work[tank2]["changes"] == {"active_until": [None, MINUTE]}
    assert tank1_work["reasons"] == ["activity_changed"]
    assert (tank1_work["retract"], tank1_work["calculate"]) == ([[0, MINUTE]], [[MINUTE, MINUTE + 1]])
    assert (work[tank2]["work"]["retract"], work[tank2]["work"]["calculate"]) == ([[MINUTE, MINUTE + 1]], [])
    shown = "\n".join(deployment_preview([preview], verbose=True))
    assert f"""  bounded / {tank2}  (rebound)
    active_until         unbounded → 1970-01-01 00:01
    Retract              1970-01-01 00:01 – 1970-01-01 00:01:00.000000001
    Existing output rows 1""" in shown
    # A running total: where a result changes, it carries on.
    assert "bounded reads its own output: once a result changes from 1970-01-01, it carries on" in shown

    (result,) = install(manager, bounded)
    assert totals() == {tank1: [3.0], tank2: [5.0]}
    shown = {item["scope"]: (item.get("active_from"), item.get("active_until")) for item in result["instances"]}
    assert shown[tank1] == (MINUTE, None) and shown[tank2] == (None, MINUTE) and shown[f"{T}tank3"] == (MINUTE, None)
    stored = manager.transforms.inspect("bounded")["definition"]
    assert (stored["active_from"], stored["scope_active"]) == (MINUTE, {tank2: {"active_from": None,
                                                                                 "active_until": MINUTE}})

    # Removing the bounds evaluates the windows again, carrying the totals.
    install(manager, running())
    assert totals() == {tank1: [1.0, 4.0], tank2: [5.0, 12.0]}


def test_activity_bounds_are_absolute_nonempty_and_leave_unbounded_declarations_unchanged(system):
    manager, client, module = system
    scope = tanks(client)

    def running(**bounds):
        return module.Running(name="checked", for_each=scope, inputs={"turbidity": turbidity(scope)}, **bounds)

    with pytest.raises(ValueError, match="absolute time"):
        running(active_from="30 days ago")
    with pytest.raises(ValueError, match="active_until must be after active_from"):
        running(active_from=MINUTE, active_until=MINUTE).declaration()
    with pytest.raises(ValueError, match="active_until must be after active_from for scope"):
        running(active_from=MINUTE, scope_active={f"{T}tank1": {"active_until": 0}}).declaration()
    with pytest.raises(ValueError, match="sets only active_from and active_until"):
        running(scope_active={f"{T}tank1": {"start": 0}}).declaration()
    with pytest.raises(ValueError, match="replacement port cannot take active bounds"):
        replace(module.Double(name="d", measurement=turbidity(scope)).declaration(), active_from=0)

    # An unbounded declaration keeps the form 0.4.3 stored, and reads back.
    plain = running().to_dict()
    assert not {"active_from", "active_until", "scope_active"} & set(plain)
    assert Declaration.from_dict(plain) == running().declaration()
    bounded = running(active_from="2024-10-01T00:00:00Z").declaration()
    assert Declaration.from_dict(bounded.to_dict()) == bounded
    assert bounded.active_from == 1_727_740_800_000_000_000


def test_activity_bounds_survive_restart_without_a_rebuild(server, tmp_path):
    _, _, module = server
    with epoch_server(tmp_path / "data", read_batch_size=1) as (manager, http, client):
        populate(manager, client)
        transform = module.Running(name="restarted", for_each=tanks(client),
                                   inputs={"turbidity": turbidity(tanks(client))}, active_from=MINUTE)
        install(manager, transform)
        before = manager.core.engine.snapshot().epoch
        assert values(client, output_reference("restarted", f"{T}tank1", "total")) == [3.0]
    with epoch_server(tmp_path / "data", read_batch_size=1) as (manager, http, client):
        assert manager.transforms.inspect("restarted")["definition"]["active_from"] == MINUTE
        assert values(client, output_reference("restarted", f"{T}tank1", "total")) == [3.0]
        # A reload of the same configuration changes nothing.
        install(manager, transform)
        assert values(client, output_reference("restarted", f"{T}tank1", "total")) == [3.0]
        evaluated = [instance for epoch in manager.core.engine.epochs(before, 1000)
                     for instance in epoch["report"].get("instances", {}).values()
                     if instance.get("evaluated")]
        assert evaluated == []


def test_summary_handles_follow_names_and_retained_changes(system, monkeypatch):
    manager, client, module = system
    declaration = module.Mean(name="tracked", for_each=tanks(client),
                              inputs={"turbidity": turbidity(tanks(client))})
    before = manager.core.engine.snapshot().epoch
    install(manager, declaration)

    # Neither listing nor an empty filter may hash the plan or its scopes.
    with monkeypatch.context() as patch:
        def unexpected(*args):
            raise AssertionError("expanded a version during compact inspection")

        patch.setattr("acquirium.transforms._digest", unexpected)
        listing = client.list_transforms()
        handle = listing["tracked"]
        assert handle.summary["instance_statuses"] == {"active": 2, "waiting": 1}
        assert handle.instances(status="failed") == []
        patch.setattr(client.client._http, "get", unexpected)
        assert "tracked" in repr(listing)

    tank = handle.instance(f"{T}tank1")
    assert tank.status()["scope"] == tank.scope
    assert tank.outputs["mean"].history()["versions"][0]["number"] == 2
    assert handle.activity(after=before)["events"]
    change, = handle.history(after=before, scope=tank.scope)["events"]
    assert change["rows"]["instances_since"] == 1
    assert change["examples"]["bindings_since"]["instance"] == tank.scope
    install(manager)
    assert handle.status() is None
    assert handle.history(after=before)["events"][-1]["action"] == "removed"
    install(manager, declaration)
    assert handle.status()["epoch"] > handle.summary["epoch"]
    assert [e["action"] for e in handle.history(after=before)["events"]] == [
        "installed", "removed", "installed"]


@pytest.mark.parametrize("kind", ["history", "activity"])
@pytest.mark.parametrize("after, start, end", [(None, 100, 700), (0, 0, 600), (200, 200, 700)])
def test_transform_history_paging_keeps_first_boundary(kind, after, start, end):
    """An empty middle page and concurrent writes must not change the range."""
    from unittest.mock import Mock
    from acquirium.Client.observations import TransformHandle

    calls = []

    def observe(path, **params):
        assert path == "transforms/meter" and params["scope"] == "hall" and params["kind"] == kind
        latest = 900 if calls else 700
        count = params["limit"]
        assert 1 <= count <= 256
        left = latest - count if params["after"] is None else params["after"]
        right = min(latest, left + count)
        calls.append((left, right))
        return dict(after=left, through=right, latest=latest, retention=0,
                    events=[i for i in (start + 1, end, end + 1) if left < i <= right],
                    unavailable=[i for i in (start + 2, end - 1) if left < i <= right])

    client = Mock()
    client.observation.side_effect = observe
    handle = TransformHandle(client, {"name": "meter"})
    result = getattr(handle, kind)(after=after, limit=600, scope="hall")
    assert result == dict(after=start, through=end, latest=700, retention=0,
                          events=[start + 1, end], unavailable=[start + 2, end - 1])
    assert sum(right - left for left, right in calls) == end - start
    with pytest.raises(ValueError, match="limit"):
        getattr(handle, kind)(limit=0)

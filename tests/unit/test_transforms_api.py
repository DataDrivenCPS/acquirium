"""aq.Transform and aq.CanonicalTransform end to end: scopes, inputs, frames, and installation."""
import importlib.util
import sys

import pytest

import acquirium as aq
from acquirium.transforms import AmbiguousInputs, output_reference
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

    (report,) = client.preview(transform)
    assert report["dry_run"] and report["within_limits"]
    assert report["warnings"] == [f"{T}tank3: input 'turbidity' matches no streams"]
    assert instances(report) == {f"{T}tank1": "ready", f"{T}tank2": "ready", f"{T}tank3": "waiting"}
    (match,) = tank1(report)["inputs"]["turbidity"]["matches"]
    assert match["stream"] == REF1 and match["point"] == f"{T}p1"
    assert match["aliases"] == {"tank": f"{T}tank1", "turbidity": f"{T}p1"}
    work = tank1(report)["work"]
    assert (work["windows"], work["input_rows"], work["output_rows"]) == (1, 2, 0)
    assert [change["change"] for change in report["changes"]] == ["added"] * 3
    assert client.list_transforms()["transforms"] == []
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

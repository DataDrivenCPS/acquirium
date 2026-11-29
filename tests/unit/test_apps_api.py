"""aq.App and aq.Canonical end to end: queries, groups, frames, and deployment."""
import importlib.util
import sys

import pytest

import acquirium as aq
from acquirium.apps import output_reference
from acquirium.internals.models import compute_stream_uri
from tests.epoch_helpers import epoch_server

NTU = "http://qudt.org/vocab/unit/NTU"
MILLI_NTU = "http://qudt.org/vocab/unit/MilliNTU"
TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"
TEMPERATURE = "http://qudt.org/vocab/quantitykind/Temperature"
DEG_C = "http://qudt.org/vocab/unit/DEG_C"
DEG_F = "http://qudt.org/vocab/unit/DEG_F"
S223 = "http://data.ashrae.org/standard223#"
T = "urn:apps-api#"
MINUTE = 60_000_000_000

FUNCTIONS = '''import polars as pl


def mean(frame, context):
    return {"mean": frame["value"].mean()}


def worst(frame, context):
    rows = frame.drop_nulls("value").sort("value", descending=True)
    if rows.is_empty():
        return {"value": None, "tank": None}
    return {"value": rows["value"][0], "tank": rows["tank"][0]}


def describe(frame, context):
    return {"group": context["group"] + " " + str(context["parameters"]["label"])}


def double(frame, context):
    return frame.select("time", pl.col("value") * 2)


def plus_one(frame, context):
    return frame.select("time", pl.col("value") + 1)


def running_total(frame, context, previous):
    return {"total": previous.value("total", 0.0) + frame["value"].sum()}


def count(frame, context):
    return {"count": frame.height}


def no_ports(frame, context):
    return {}


if __name__ == "__main__":
    raise SystemExit("deploy code; never runs on the worker")
'''


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    root = tmp_path_factory.mktemp("apps-api")
    path = root / "apps_api_functions.py"
    path.write_text(FUNCTIONS)
    spec = importlib.util.spec_from_file_location("apps_api_functions", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with epoch_server(root / "data", read_batch_size=1) as (manager, http, client):
        client.insert_graph(f"""
            <{T}plant> a <{T}Plant> ; <{T}contains> <{T}tank1>, <{T}tank2> .
            <{T}tank1> a <{T}Tank> ; <{S223}hasProperty> <{T}p1> .
            <{T}tank2> a <{T}Tank> ; <{S223}hasProperty> <{T}p2> .
        """, source_id="apps-api")
        client.register_streams([
            dict(source_id="apps-api", stream_name="t1", property_uri=f"{T}p1", unit=NTU, quantity_kind=TURBIDITY),
            dict(source_id="apps-api", stream_name="t2", property_uri=f"{T}p2", unit=NTU, quantity_kind=TURBIDITY),
        ])
        for name, rows in (("t1", [(0, 1.0), (MINUTE, 3.0)]), ("t2", [(0, 5.0), (MINUTE, 7.0)])):
            manager.core.wait(manager.insert_timeseries(source_id="apps-api", stream_name=name, rows=rows).receipt)
        yield manager, client, module


@pytest.fixture
def system(server):
    manager, client, module = server
    try:
        yield manager, client, module
    finally:
        manager.apps._install({})


REF1, REF2 = str(compute_stream_uri("apps-api", "t1")), str(compute_stream_uri("apps-api", "t2"))


def tanks(client):
    return (client.query().entity(f"{T}Tank", alias="tank")
            .measurement(alias="turbidity", quantity_kind=TURBIDITY))


def plant(client):
    return (client.query().entity(f"{T}Plant", alias="plant")
            .related(f"{T}Tank", alias="tank", via=f"{T}contains")
            .measurement(alias="turbidity", quantity_kind=TURBIDITY))


def values(client, ref, **options):
    return client.client.timeseries_df(ref, **options)["value"].to_list()


def text(client, ref):
    return client.client.timeseries_df(ref, value_mode="text")["value"].to_list()


def test_entity_groups_attach_outputs_to_the_entity(system):
    manager, client, module = system
    app = aq.App(name="tank-mean", group="tank", inputs={"turbidity": tanks(client)},
                 outputs={"mean": aq.Output(unit=NTU)}, function=module.mean, window=aq.FixedBucket("1h"))
    (result,) = client.deploy(app)
    assert result["status"] in ("active", "pending") and result["matches"] == {"turbidity": 2}
    assert values(client, output_reference("tank-mean", f"{T}tank1", "mean")) == [2.0]
    assert values(client, output_reference("tank-mean", f"{T}tank2", "mean")) == [6.0]
    found = client.query().entity(uri=f"{T}tank2", alias="tank").measurement(app="tank-mean", port="mean")
    assert found.dataframe(shape="narrow")["value_numeric"].to_list() == [6.0]


def test_a_rollup_sees_each_rows_tank(system):
    manager, client, module = system
    app = aq.App(name="plant-worst", group="plant", inputs={"turbidity": plant(client)},
                 outputs={"value": aq.Output(unit=NTU), "tank": aq.Output(value_kind="text")},
                 function=module.worst, window=aq.Pointwise())
    client.deploy(app)
    assert values(client, output_reference("plant-worst", f"{T}plant", "value")) == [5.0, 7.0]
    assert text(client, output_reference("plant-worst", f"{T}plant", "tank")) == [f"{T}tank2"] * 2


def test_measurement_groups_are_found_from_their_point(system):
    manager, client, module = system
    counts = aq.App(name="counts", group="turbidity", inputs={"turbidity": tanks(client)},
                    outputs={"count": aq.Output()}, function=module.count, window=aq.FixedBucket("1h"))
    client.deploy(counts)
    # A measurement chained from the turbidity point finds the output grouped by it.
    found = (client.query().entity(uri=f"{T}tank1", alias="tank").measurement(alias="turbidity")
             .measurement(frm="turbidity", alias="count", app="counts", port="count"))
    assert found.drop("turbidity").dataframe(shape="narrow")["value_numeric"].to_list() == [2.0]
    # An app reads it with the same query; the point it starts from is not an input.
    total = aq.App(name="count-total", group="turbidity", inputs={"count": found},
                   outputs={"count": aq.Output()}, function=module.count, window=aq.FixedBucket("1h"))
    client.deploy(total)
    assert values(client, output_reference("count-total", f"{T}p1", "count")) == [1.0]


def test_all_groups_and_parameters(system):
    manager, client, module = system
    app = aq.App(name="describe", group="tank", inputs={"turbidity": tanks(client)},
                 outputs={"group": aq.Output(value_kind="text")}, function=module.describe,
                 window=aq.FixedBucket("1h"), parameters={"label": "default"},
                 group_parameters={f"{T}tank2": {"label": "second"}})
    client.deploy(app)
    assert text(client, output_reference("describe", f"{T}tank1", "group")) == [f"{T}tank1 default"]
    assert text(client, output_reference("describe", f"{T}tank2", "group")) == [f"{T}tank2 second"]
    everything = aq.App(name="everything", group=aq.ALL, inputs={"turbidity": tanks(client)},
                        outputs={"mean": aq.Output()}, function=module.mean, window=aq.FixedBucket("1h"))
    client.deploy(everything)
    assert values(client, output_reference("everything", "everything", "mean")) == [4.0]


def test_canonical_stages_replace_reads_and_inputs(system):
    manager, client, module = system
    doubled = aq.Canonical(name="doubled", measurement=tanks(client), function=module.double, window=aq.Pointwise())
    shifted = aq.Canonical(name="shifted", measurement=doubled, function=module.plus_one, window=aq.Pointwise())
    mean = aq.App(name="canonical-mean", group="tank", inputs={"turbidity": tanks(client)},
                  outputs={"mean": aq.Output()}, function=module.mean, window=aq.FixedBucket("1h"))
    client.deploy(mean, shifted, doubled)
    assert values(client, REF1) == [3.0, 7.0]
    assert values(client, REF1, view="raw") == [1.0, 3.0]
    assert tanks(client).view("raw").dataframe(shape="narrow")["value_numeric"].sort().to_list() == [1, 3, 5, 7]
    middle = client.query().measurement(app="doubled").dataframe(shape="narrow")["value_numeric"]
    assert middle.sort().to_list() == [2.0, 6.0, 10.0, 14.0]
    assert values(client, output_reference("canonical-mean", f"{T}tank1", "mean")) == [5.0]
    with pytest.raises(Exception, match="doubled"):
        client.remove(doubled)
    client.remove(shifted, doubled)
    assert values(client, REF1) == [1.0, 3.0]


def test_canonical_units_convert_before_the_function(system):
    manager, client, module = system
    client.register_streams([dict(source_id="apps-api", stream_name="temp", property_uri=f"{T}temp",
                                  unit=DEG_C, quantity_kind=TEMPERATURE)])
    client.insert_graph(f"<{T}heater> a <{T}Heater> ; <{S223}hasProperty> <{T}temp> .", source_id="apps-api-heater")
    manager.core.wait(manager.insert_timeseries(source_id="apps-api", stream_name="temp", rows=[(0, 100.0)]).receipt)
    temperature = client.query().entity(f"{T}Heater", alias="heater").measurement(alias="temperature")
    fahrenheit = aq.Canonical(name="fahrenheit", measurement=temperature, function=module.plus_one,
                              window=aq.Pointwise(), unit=DEG_F)
    client.deploy(fahrenheit)
    ref = str(compute_stream_uri("apps-api", "temp"))
    assert values(client, ref) == [pytest.approx(213.0)]
    assert values(client, ref, view="raw") == [100.0]
    assert client.client.stream_views([ref])["streams"][ref]["unit"] == DEG_F


def test_sequential_functions_take_previous(system):
    manager, client, module = system
    app = aq.App(name="running", group="tank", inputs={"turbidity": tanks(client)},
                 outputs={"total": aq.Output()}, function=module.running_total, window=aq.Pointwise())
    assert app.to_dict()["function"]["sequential"] is True
    client.deploy(app)
    assert values(client, output_reference("running", f"{T}tank1", "total")) == [1.0, 4.0]


def test_preview_reports_groups_and_changes_nothing(system):
    manager, client, module = system
    app = aq.App(name="preview", group="tank", inputs={"turbidity": tanks(client)},
                 outputs={"mean": aq.Output()}, function=module.mean, window=aq.FixedBucket("1h"))
    (report,) = client.preview(app)
    assert report["groups"] == {f"{T}tank1": {"turbidity": [REF1]}, f"{T}tank2": {"turbidity": [REF2]}}
    assert len(report["instances"]) == 2
    assert client.list_apps()["apps"] == []


def test_mixed_units_in_one_input_fail_at_deploy(system):
    manager, client, module = system
    client.register_streams([
        dict(source_id="apps-api", stream_name="b1", property_uri=f"{T}b1", unit=NTU, quantity_kind=TURBIDITY),
        dict(source_id="apps-api", stream_name="b2", property_uri=f"{T}b2", unit=MILLI_NTU, quantity_kind=TURBIDITY),
    ])
    client.insert_graph(f"<{T}basin> a <{T}Basin> ; <{S223}hasProperty> <{T}b1>, <{T}b2> .", source_id="apps-api-basin")
    basin = client.query().entity(f"{T}Basin", alias="basin").measurement(alias="turbidity")
    app = aq.App(name="mixed", group="basin", inputs={"turbidity": basin},
                 outputs={"mean": aq.Output()}, function=module.mean, window=aq.FixedBucket("1h"))
    with pytest.raises(Exception, match="different units.*MilliNTU.*aq.Canonical"):
        client.deploy(app)


def test_declarations_state_their_group_window_and_ports(system):
    manager, client, module = system
    base = dict(name="bad", inputs={"turbidity": tanks(client)}, outputs={"mean": aq.Output()},
                function=module.mean, window=aq.Pointwise())
    with pytest.raises(TypeError):
        aq.App(**{key: value for key, value in base.items() if key != "window"}, group="tank")
    with pytest.raises(ValueError, match="no alias 'pump'.*'tank', 'turbidity'"):
        aq.App(**base, group="pump").to_dict()
    with pytest.raises(ValueError, match="exactly one measurement"):
        aq.App(**{**base, "inputs": {"x": client.query().entity(f"{T}Tank", alias="tank")}}, group="tank").to_dict()
    with pytest.raises(ValueError, match="top level"):
        aq.App(**{**base, "function": lambda frame, context: {}}, group="tank").to_dict()
    app = aq.App(**{**base, "function": module.no_ports}, group="tank")
    client.deploy(app)
    assert "every declared output" in (client.inspect_app("bad")["app"]["error"] or "")

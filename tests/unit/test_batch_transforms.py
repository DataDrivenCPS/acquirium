"""Batch equivalence, dispatch through captured modules, and scalar retry."""

import importlib.util
import json
from time import monotonic, sleep

import polars as pl
import pyarrow as pa
import pytest
from escapement import Engine

import acquirium as aq
from acquirium import functions as f
from acquirium.transforms import Transforms
from scripts.transforms.hourly_outliers import hourly_outliers
from scripts.transforms.interpolated_outliers import interpolated_outliers
from tests.epoch_helpers import plan, readings

HOUR = 3_600_000_000_000
TIME = pl.Datetime("ns", "UTC")
FIXED = aq.FixedBucket("1h").to_dict()
ROLES = {"measurement": {"collection": False, "aliases": ["data"]}}


def run_inputs(groups, width=HOUR):
    """Build the three Polars frames of a worker call, including shared streams."""
    win, inputs, rows = [], [], []
    for i, (scope, anchor, context, points) in enumerate(groups):
        win.append((i, scope, anchor, anchor, anchor, anchor + width))
        inputs.append((i, "measurement", "raw", json.dumps(context)))
        for index, value in enumerate(points):
            number, text = (None, value) if isinstance(value, str) else (value, None)
            rows.append((i, "measurement", "raw", anchor + index + 1, number, text))
    return (
        pl.DataFrame(rows, orient="row", schema={
            "window": pl.UInt32, "role": pl.String, "stream": pl.String, "time": TIME,
            "value": pl.Float64, "text": pl.String,
        }),
        pl.DataFrame(win, orient="row", schema={
            "window": pl.UInt32, "instance": pl.String, "anchor_ns": pl.Int64,
            "anchor": TIME, "body_start": TIME, "body_end": TIME,
        }),
        pl.DataFrame(inputs, orient="row", schema={
            "window": pl.UInt32, "role": pl.String, "stream": pl.String, "context": pl.String,
        }),
    )


def test_packaged_hourly_cleaner_matches_scalar_windows():
    """Both paths must retain constant hours and filter even small genuine outliers."""
    function, modules, *_ = Transforms(None, None, None)._function(hourly_outliers.declaration(), None, None)
    namespace = {"__name__": function["module"]}
    exec(modules[0][-1], namespace)
    calc = namespace[function["name"]]
    groups = [
        ("a", -HOUR, {}, [0.1] * 12), ("a", 0, {}, ["FAULT", "OFF"]),
        ("a", HOUR, {}, [1.] * 10 + [1000., "FAULT"]), ("b", 0, {}, [1.]),
        ("b", HOUR, {}, [2., 2., 2., 2., 3.]),
        # These constant hours can have a rounded mean and either zero
        # or a tiny positive standard deviation. Text does not count.
        ("b", 2 * HOUR, {}, [282.68] * 12),
        ("b", 3 * HOUR, {}, [59.84] * 11),
        ("b", 4 * HOUR, {}, [59.84] * 5 + ["OFF"] + [59.84] * 6),
        ("b", 5 * HOUR, {}, [1.] * 11 + [1.00000000001]),
        ("c", 0, {}, [0.3] * 12),
    ]
    rows, windows, bindings = run_inputs(groups)
    output = calc.__escapement_batch__(rows, windows, bindings, {"parameters": {}})["canonical"]
    # Split the first and last constant hours even with one thread.
    split = pl.concat([rows.head(11), rows.slice(11, rows.height - 22), rows.tail(11)], rechunk=False)
    assert calc.__escapement_batch__(split, windows, bindings, {"parameters": {}})["canonical"].equals(output)
    # Only these two readings are outside their respective bounds.
    expected = rows.filter(~pl.col("value").is_in([1000., 1.00000000001]).fill_null(False))
    assert output.equals(expected.select(output.columns))
    for i, (scope, start, _, _) in enumerate(groups):
        context = dict(instance=scope, parameters={}, anchor_ns=start, body_ns=(start, start + HOUR),
                       inputs=[bindings.row(i, named=True)])
        single = calc(rows.filter(pl.col("window") == i).drop("window"), context)
        actual = output.filter(pl.col("window") == i).drop("window")
        assert actual.equals(single["canonical"])
    assert output["time"].dtype == TIME


def test_six_hour_interpolation_respects_timestamps_boundaries_and_scope():
    """A fault between neighbors stays text and edge outliers have no extrapolation."""
    declaration = interpolated_outliers.declaration()
    fn, modules, *_ = Transforms(None, None, None)._function(declaration, None, None)
    namespace = {"__name__": fn["module"]}
    exec(modules[0][-1], namespace)
    calc = namespace[fn["name"]]
    width = 6 * HOUR
    points = [10., 1000., "FAULT", 12., 11., 10., 12.]
    groups = [
        ("a", -width, {}, [10., 10., 1000.]),
        ("a", 0, {}, points), ("b", 0, {}, points),
        ("a", width, {}, [1000., 12., 12.]),
        ("a", 2 * width, {}, [0., 0., 1000.]),
        ("a", 3 * width, {}, ["OFF", 1., 1000.]),
        ("a", 4 * width, {}, ["FAULT"]),
    ]
    rows, windows, bindings = run_inputs(groups, width)
    # Numeric neighbors at 1 and 5 ns bracket the spike at 2 ns.
    time = pl.col("time").cast(pl.Int64)
    rows = rows.with_columns((time + (time >= 4).cast(pl.Int64)).cast(TIME).alias("time"))
    params = {"a": {"threshold": 3.5}, "b": {"threshold": 1000.}}
    result = calc.__escapement_batch__(rows, windows, bindings, {"parameters": params})["canonical"]
    for i, (scope, start, _, _) in enumerate(groups):
        context = dict(instance=scope, parameters=params[scope], anchor_ns=start,
                       body_ns=(start, start + width), inputs=[bindings.row(i, named=True)])
        single = calc(rows.filter(pl.col("window") == i).drop("window"), context)
        actual = result.filter(pl.col("window") == i).drop("window")
        assert actual.equals(single["canonical"])
    assert result.filter(pl.col("window") == 1)["value"][1] == 10.5
    assert result.filter(pl.col("window") == 2)["value"][1] == 1000.
    assert result.filter(pl.col("window").is_in([0, 3])).height == 4


def test_binding_context_is_local_to_each_window():
    """The same input stream can carry distinct metadata in two scopes."""
    class Batch(aq.Transform):
        def calculate_batch(self, inputs, windows, parameters):
            assert windows["scope"].to_list() == ["a", "b"]
            assert parameters["b"] == {"offset": 1}
            assert inputs["quiet"].is_empty()
            assert inputs["measurement"]["tank"].to_list() == ["A", "B"]
            return {"out": inputs["measurement"].select("window", "time", "value")}

    units = dict(from_multiplier="2", to_multiplier="1", from_offset="1", to_offset="0")
    frames = run_inputs([
        ("a", 0, {"aliases": {"tank": "A"}}, [3.]),
        ("b", 0, {"aliases": {"tank": "B"}, "conversion": units}, [3.]),
    ])
    roles = {"measurement": {"collection": True, "aliases": ["tank"]},
             "quiet": {"collection": False, "aliases": []}}
    calc = f.calculation(Batch, FIXED, {"out": "numeric"}, roles)
    result = calc.__escapement_batch__(*frames, {"parameters": {"b": {"offset": 1}}})
    assert result["out"]["value"].to_list() == [3., 8.]


def test_unsupported_calls_stay_scalar():
    """Sequential work, incompatible schemas and subclasses must not inherit a fast path."""
    class Child(type(hourly_outliers)):
        def calculate(self, readings, context):
            return readings.select("time", "value")

    def enabled(cls=type(hourly_outliers), window=FIXED, roles=ROLES, **kw):
        calc = f.calculation(cls, window, {"canonical": None}, roles, **kw)
        return hasattr(calc, "__escapement_batch__")

    assert enabled()
    assert not enabled(Child)
    assert not enabled(sequential=True)
    assert not enabled(window={"kind": "pointwise"})
    assert not enabled(roles={"measurement": {"collection": True, "aliases": ["window"]}})


def test_captured_helper_batch_and_scalar_retry(tmp_path):
    """Prove the real worker can dispatch a batch and retry an invalid one."""
    helper = tmp_path / "local_batch_helper.py"
    helper.write_text("def twice(rows): return rows.select('window', 'time', rows['value'] * 2)\n")
    marker = tmp_path / "batch"
    source = tmp_path / "calculation.py"
    source.write_text(f'''from pathlib import Path
import acquirium as aq
import polars as pl

class Twice(aq.Transform):
    inputs = ("x",)
    outputs = {{"out": aq.Output()}}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        if context["output_time"].hour == 0:
            raise AssertionError("the valid batch unexpectedly fell back")
        return {{"out": inputs["x"].select("time", pl.col("value") * 2)}}

    def calculate_batch(self, inputs, windows, parameters):
        import local_batch_helper
        Path({str(marker)!r}).write_text(str(windows.height))
        rows = local_batch_helper.twice(inputs["x"])
        if windows["output_time"].dt.hour().min() == 1:
            return NotImplemented
        if windows["output_time"].dt.hour().min() == 2:
            rows = rows.with_columns(pl.lit(9999).alias("window"))
        return {{"out": rows}}
''')
    spec = importlib.util.spec_from_file_location("calculation", source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    cls = module.Twice
    declaration = cls(name="twice", inputs={"x": aq.Query().measurement()}).declaration()
    fn, modules, *_ = Transforms(None, None, None)._function(declaration, None, None)
    spec = plan(source, name="twice", width=HOUR)
    spec["templates"][0]["definition"]["function"] = fn
    spec["bindings"][0]["context"] = "{}"
    helper.unlink()
    with Engine.open(tmp_path / "batch.duckdb", workers=1) as engine:
        engine.snapshot(after=engine.activate("install", spec, modules=modules))
        for hour in range(3):
            data = pa.table({"stream": ["urn:sensor"], "time": [hour * HOUR + 1],
                             "number": [hour + 1.], "text": pa.nulls(1, pa.string())})
            snapshot = engine.snapshot(after=engine.write("sensor", str(hour), data))
            assert readings(snapshot, "urn:derived") == [2. * (i + 1) for i in range(hour + 1)]
            assert marker.read_text() == "1"
            marker.unlink()


def test_hourly_history_and_correction_survive_reopen(tmp_path):
    """Correct an outlier to make the hour constant and check every reading after restart."""
    from acquirium.transforms import _window_and_roles

    declaration = hourly_outliers.declaration()
    fn, modules, *_ = Transforms(None, None, None)._function(declaration, None, None)
    window, roles = _window_and_roles(declaration)
    name = declaration.name
    spec = {
        "templates": [{"id": name, "annotations": None, "definition": {
            "function": fn, "window": window, "roles": roles, "ports": ["canonical"],
        }}],
        "instances": [{"template": name, "key": "a", "parameters": {}, "annotations": None,
                       "outputs": {"canonical": "clean"}}],
        "bindings": [{"template": name, "instance": "a", "role": "measurement", "stream": "raw",
                      "valid_from": None, "valid_to": None, "context": '{"aliases":{"data":"a"}}'}],
    }
    path = tmp_path / "hourly.duckdb"
    seed = pa.table({
        "stream": ["raw"] * 12, "time": [*range(1, 12), HOUR + 7],
        "number": [59.84] * 10 + [100., None], "text": [None] * 11 + ["FAULT"],
    })
    with Engine.open(path, workers=1) as engine:
        engine.snapshot(after=engine.write("sensor", "seed", seed))
        engine.snapshot(after=engine.activate("hourly", spec, modules=modules))
        # Activation can publish before the existing history has been built.
        deadline = monotonic() + 20
        while engine.status()["backfilling"]:
            assert monotonic() < deadline, engine.status()
            sleep(0.01)
        assert readings(engine.snapshot(), "clean") == [59.84] * 10 + ["FAULT"]
        patch = seed.slice(10, 1).set_column(2, "number", pa.array([59.84]))
        engine.snapshot(after=engine.write("sensor", "fix", patch))
    with Engine.open(path, workers=1) as engine:
        assert readings(engine.snapshot(), "clean") == [59.84] * 11 + ["FAULT"]


def test_invalid_batch_signature_fails_when_the_class_is_declared():
    class Invalid(aq.CanonicalTransform):
        window = aq.FixedBucket("1h")

        def calculate(self, readings, context):
            return readings.select("time", "value")

        def calculate_batch(self, readings):
            return readings

    with pytest.raises(ValueError, match="calculate_batch"):
        Invalid(name="bad", measurement=aq.Query().measurement()).declaration()

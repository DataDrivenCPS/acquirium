"""The worker's calling convention: frames, context, previous, and results."""
from datetime import datetime, timedelta, timezone
import json

import polars as pl
import pytest

from acquirium import functions as f

TIME = pl.Datetime("us", "UTC")
AT = datetime(2026, 1, 1, 10, 0, 40, 123456, tzinfo=timezone.utc)
NS = 1767261640123456000
POINTWISE = {"kind": "pointwise"}


def native_frame(times=(NS, NS + 1000), streams=("urn:raw", "urn:raw")):
    return pl.DataFrame({
        "role": ["raw"] * len(times), "stream": list(streams),
        "time": pl.Series(times).cast(pl.Datetime("ns", "UTC")),
        "value": [12., None][:len(times)], "text": [None, "Fault"][:len(times)],
    })


def binding(stream="urn:raw", aliases=None, conversion=None, **extra):
    context = {"aliases": aliases or {}}
    if conversion:
        context["conversion"] = conversion
    return {"role": "raw", "stream": stream, "context": json.dumps(context), "reads_ns": (None, None), **extra}


def native_context(anchor=NS, inputs=None, parameters=None):
    return {
        "template": "mean", "instance": "urn:tank", "parameters": parameters or {},
        "anchor_ns": anchor, "body_ns": (anchor, anchor + 1),
        "inputs": inputs or [binding()],
    }


def run(calculate, ports=None, *, frame=None, context=None, window=POINTWISE, **options):
    adapter = f.calculation(calculate, window, ports or {"out": "numeric"}, **options)
    return adapter(native_frame() if frame is None else frame, context or native_context())


def test_frames_carry_inputs_streams_and_one_column_per_alias():
    seen = {}

    def calculate(frame, context):
        seen["frame"], seen["context"] = frame, context
        return {"out": None}

    inputs = [binding("urn:a", {"plant": "urn:plant", "tank": "urn:t1"}),
              binding("urn:b", {"plant": "urn:plant", "tank": "urn:t2"})]
    frame = native_frame(streams=("urn:a", "urn:b"))
    run(calculate, frame=frame, context=native_context(inputs=inputs, parameters={"limit": 2}))
    public = seen["frame"]
    assert public.columns == ["time", "value", "text", "input", "stream", "plant", "tank"]
    assert public["time"].dtype == TIME
    assert public["tank"].to_list() == ["urn:t1", "urn:t2"]
    assert public["input"].to_list() == ["raw", "raw"]
    assert seen["context"] == {
        "output_time": AT, "window_start": AT, "window_end": AT + timedelta(microseconds=1),
        "group": "urn:tank", "parameters": {"limit": 2},
    }


def test_rolling_windows_report_their_reach():
    seen = {}

    def calculate(frame, context):
        seen.update(context)
        return {"out": None}

    window = {"kind": "rolling", "lookback_ns": 1000, "step_ns": 1000, "lookahead_ns": 0, "origin_ns": 0}
    run(calculate, window=window)
    assert seen["window_start"] == AT - timedelta(microseconds=1)
    assert seen["window_end"] == AT + timedelta(microseconds=1)


def test_app_results_are_one_value_per_declared_port_at_the_output_time():
    def calculate(frame, context):
        return {"mean": frame["value"].mean(), "status": "OK", "absent": None}

    outputs = run(calculate, {"mean": "numeric", "status": "text", "absent": "numeric"})
    assert outputs["mean"].row(0) == (AT, 12.0, None)
    assert outputs["status"].row(0) == (AT, None, "OK")
    assert outputs["absent"].is_empty()
    assert all(output.schema == f.SCHEMA for output in outputs.values())


@pytest.mark.parametrize("result, error, match", [
    ({}, ValueError, r"missing \['out'\]"),
    ({"out": 1, "extra": 2}, ValueError, r"unexpected \['extra'\]"),
    ([1], TypeError, "returns a dict"),
    ({"out": "high"}, TypeError, "must be a number"),
    ({"out": True}, TypeError, "must be a number"),
    ({"out": pl.DataFrame({"time": [AT], "value": [1.0]})}, TypeError, "must be a number"),
])
def test_app_results_are_checked(result, error, match):
    with pytest.raises(error, match=match):
        run(lambda frame, context: result)


def test_text_ports_take_strings():
    with pytest.raises(TypeError, match="must be a string"):
        run(lambda frame, context: {"out": 1.0}, {"out": "text"})


def test_canonical_results_keep_the_row_at_the_output_time():
    def calculate(frame, context):
        return frame.select("time", pl.col("value").fill_null(0) * 2)

    (port, output), = run(calculate, {"clean": "numeric"}, replaced=["raw"]).items()
    assert port == "clean" and output.row(0) == (AT, 24.0, None)
    empty = run(lambda frame, context: frame.select("time", "value").head(0), {"clean": "numeric"},
                replaced=["raw"])["clean"]
    assert empty.is_empty() and empty.schema == f.SCHEMA
    with pytest.raises(TypeError, match="Polars DataFrame"):
        run(lambda frame, context: {"clean": 1.0}, {"clean": "numeric"}, replaced=["raw"])
    with pytest.raises(ValueError, match="unexpected canonical columns"):
        run(lambda frame, context: frame.select("time", "value", "input"), {"clean": "numeric"},
            replaced=["raw"])


def test_canonical_inputs_are_converted_to_the_declared_unit():
    seen = {}

    def calculate(frame, context):
        seen["values"] = frame["value"].to_list()
        return frame.select("time", "value")

    # Celsius to Fahrenheit: (value + 273.15) * 1 / (5/9) - 459.67
    conversion = {"from_multiplier": "1", "from_offset": "273.15",
                  "to_multiplier": str(5 / 9), "to_offset": "459.67"}
    run(calculate, {"clean": "numeric"}, replaced=["raw"],
        context=native_context(inputs=[binding(conversion=conversion)]))
    assert seen["values"][0] == pytest.approx(53.6)


def test_sequential_functions_see_the_previous_windows_values():
    seen = {}

    def calculate(frame, context, previous):
        seen["previous"] = previous
        return {"total": previous.value("total", 0.0) + 1}

    own = binding("urn:own", port="total")
    earlier = pl.DataFrame({
        "role": ["previous"], "stream": ["urn:own"],
        "time": pl.Series([NS - 1000]).cast(pl.Datetime("ns", "UTC")), "value": [4.0], "text": [None],
    })
    frame = pl.concat([native_frame(), earlier])
    outputs = run(calculate, {"total": "numeric"}, sequential=True, frame=frame,
                  context=native_context(inputs=[binding(), own]))
    assert seen["previous"].output_time == AT - timedelta(microseconds=1)
    assert outputs["total"]["value"].to_list() == [5.0]
    first = run(calculate, {"total": "numeric"}, sequential=True)
    assert seen["previous"].output_time is None and first["total"]["value"].to_list() == [1.0]


@pytest.mark.parametrize("ns", [NS, -1000, 0])
def test_public_datetime_roundtrip_is_exact(ns):
    public, _, _ = f._call_input(native_frame([ns, ns + 1000]), native_context(ns), POINTWISE)
    assert public["time"].dtype == TIME
    assert public["time"].dt.epoch("ns")[0] == ns


def test_submicrosecond_values_are_rejected_instead_of_collapsing():
    with pytest.raises(ValueError, match="microsecond precision"):
        run(lambda frame, context: {"out": None}, frame=native_frame([NS, NS + 1]))
    with pytest.raises(ValueError, match="microsecond precision"):
        f._call_input(native_frame(), native_context(NS + 1), POINTWISE)


def test_canonical_output_dates_cannot_overflow_the_engine_timestamp_range():
    far = pl.DataFrame({"time": [datetime(3000, 1, 1, tzinfo=timezone.utc)], "value": [1.0]},
                       schema={"time": pl.Datetime("us", "UTC"), "value": pl.Float64})
    with pytest.raises(ValueError, match="supported range"):
        f._canonical_output(far, "clean", AT)


def test_app_declaration_rejects_sub_microsecond_windows():
    from datetime import timedelta as delta

    import pandas as pd

    from acquirium.app_spec import FixedBucket, PythonFunction
    from acquirium.apps import Declaration, Output, Selection

    window = FixedBucket(pd.Timedelta(1001, "ns"))
    app = Declaration("precision", {"in": Selection("SELECT ?stream ?group WHERE {}")}, {"mean": Output()},
                      PythonFunction("calculation.py", "0" * 64, "mean"), window)
    with pytest.raises(ValueError, match="microsecond precision"):
        app.to_dict()
    assert FixedBucket(delta(seconds=1)).to_dict()["width_ns"] == 10**9

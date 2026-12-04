"""The worker's calling convention: input frames, context, previous, and results."""
from datetime import datetime, timedelta, timezone
import json

import polars as pl
import pytest

from acquirium import functions as f
from acquirium.declarations import CanonicalTransform, Transform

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


ROLES = {"raw": {"collection": False, "aliases": []}}


def calculation_class(calculate, base=Transform):
    """An ``aq.Transform`` (or ``base``) subclass whose ``calculate`` calls
    ``calculate`` without ``self``."""
    return type("Calculation", (base,), {"calculate": lambda self, *arguments: calculate(*arguments)})


def run(calculate, ports=None, *, frame=None, context=None, window=POINTWISE, roles=ROLES, base=Transform, **options):
    adapter = f.calculation(calculation_class(calculate, base), window, ports or {"out": "numeric"}, roles,
                            **options)
    return adapter(native_frame() if frame is None else frame, context or native_context())


# A canonical's one port replaces its input, so it takes numbers and text.
CANONICAL = {"canonical": None}


def test_inputs_have_one_frame_per_label_and_collections_add_alias_columns():
    seen = {}

    def calculate(inputs, context):
        seen["inputs"], seen["context"] = inputs, context
        return {"out": None}

    inputs = [binding("urn:a", {"plant": "urn:plant", "tank": "urn:t1"}),
              binding("urn:b", {"plant": "urn:plant", "tank": "urn:t2"})]
    frame = native_frame(streams=("urn:a", "urn:b"))
    roles = {"raw": {"collection": True, "aliases": ["plant", "tank"]},
             "quiet": {"collection": False, "aliases": []}}
    run(calculate, frame=frame, roles=roles, context=native_context(inputs=inputs, parameters={"limit": 2}))
    collection, quiet = seen["inputs"]["raw"], seen["inputs"]["quiet"]
    assert collection.columns == ["time", "value", "text", "stream", "plant", "tank"]
    assert collection["time"].dtype == TIME
    assert collection["tank"].to_list() == ["urn:t1", "urn:t2"]
    # A bound input with no readings in the window keeps the full schema.
    assert quiet.is_empty() and quiet.columns == ["time", "value", "text", "stream"]
    assert seen["context"] == {
        "output_time": AT, "window_start": AT, "window_end": AT + timedelta(microseconds=1),
        "scope": "urn:tank", "parameters": {"limit": 2},
    }


def test_ordinary_inputs_have_no_alias_columns():
    seen = {}

    def calculate(inputs, context):
        seen.update(inputs)
        return {"out": None}

    run(calculate, context=native_context(inputs=[binding(aliases={"tank": "urn:t1"})]))
    assert seen["raw"].columns == ["time", "value", "text", "stream"]


def test_each_window_builds_the_class_without_running_init():
    class Calculation(Transform):
        def __init__(self):
            raise AssertionError("the worker never runs __init__")

        def calculate(self, inputs, context):
            # Attributes set in one window are gone in the next.
            assert not hasattr(self, "seen")
            self.seen = True
            return {"out": None}

    adapter = f.calculation(Calculation, POINTWISE, {"out": "numeric"}, ROLES)
    for _ in range(2):
        adapter(native_frame(), native_context())


def test_rolling_windows_report_their_reach():
    seen = {}

    def calculate(inputs, context):
        seen.update(context)
        return {"out": None}

    window = {"kind": "rolling", "lookback_ns": 1000, "step_ns": 1000, "lookahead_ns": 0, "origin_ns": 0}
    run(calculate, window=window)
    assert seen["window_start"] == AT - timedelta(microseconds=1)
    assert seen["window_end"] == AT + timedelta(microseconds=1)


def test_app_results_are_one_value_per_declared_port_at_the_output_time():
    def calculate(inputs, context):
        return {"mean": inputs["raw"]["value"].mean(), "status": "OK", "absent": None}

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
        run(lambda inputs, context: result)


def test_text_ports_take_strings():
    with pytest.raises(TypeError, match="must be a string"):
        run(lambda inputs, context: {"out": 1.0}, {"out": "text"})


def test_canonical_results_keep_the_row_at_the_output_time():
    def calculate(readings, context):
        return readings.select("time", pl.col("value").fill_null(0) * 2)

    (port, output), = run(calculate, CANONICAL, base=CanonicalTransform).items()
    assert port == "canonical" and output.row(0) == (AT, 24.0, None)
    # A text row stays text, as a numeric stream keeps a fault code.
    fault = run(lambda readings, context: readings.select("time", text=pl.lit("E7")), CANONICAL, base=CanonicalTransform)
    assert fault["canonical"].row(0) == (AT, None, "E7")
    empty = run(lambda readings, context: readings.select("time", "value").head(0), CANONICAL,
                base=CanonicalTransform)["canonical"]
    assert empty.is_empty() and empty.schema == f.SCHEMA
    with pytest.raises(TypeError, match="Polars DataFrame"):
        run(lambda readings, context: {"canonical": 1.0}, CANONICAL, base=CanonicalTransform)
    with pytest.raises(ValueError, match="unexpected result columns"):
        run(lambda readings, context: readings.select("time", "value", "stream"), CANONICAL, base=CanonicalTransform)


def test_canonical_inputs_are_converted_to_the_declared_unit():
    seen = {}

    def calculate(readings, context):
        seen["values"] = readings["value"].to_list()
        return readings.select("time", "value")

    # Celsius to Fahrenheit: (value + 273.15) * 1 / (5/9) - 459.67
    conversion = {"from_multiplier": "1", "from_offset": "273.15",
                  "to_multiplier": str(5 / 9), "to_offset": "459.67"}
    run(calculate, CANONICAL, base=CanonicalTransform, context=native_context(inputs=[binding(conversion=conversion)]))
    assert seen["values"][0] == pytest.approx(53.6)


def test_sequential_calculations_see_the_previous_windows_values():
    seen = {}

    def calculate(inputs, context, previous):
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
    inputs, _, _ = f._call_input(native_frame([ns, ns + 1000]), native_context(ns), POINTWISE, ROLES)
    assert inputs["raw"]["time"].dtype == TIME
    assert inputs["raw"]["time"].dt.epoch("ns")[0] == ns


def test_submicrosecond_values_are_rejected_instead_of_collapsing():
    with pytest.raises(ValueError, match="microsecond precision"):
        run(lambda inputs, context: {"out": None}, frame=native_frame([NS, NS + 1]))
    with pytest.raises(ValueError, match="microsecond precision"):
        f._call_input(native_frame(), native_context(NS + 1), POINTWISE, ROLES)


def test_canonical_output_dates_cannot_overflow_the_engine_timestamp_range():
    far = pl.DataFrame({"time": [datetime(3000, 1, 1, tzinfo=timezone.utc)], "value": [1.0]},
                       schema={"time": pl.Datetime("us", "UTC"), "value": pl.Float64})
    with pytest.raises(ValueError, match="supported range"):
        f.value_at(far, AT)


def test_app_declaration_rejects_sub_microsecond_windows():
    from datetime import timedelta as delta

    import pandas as pd

    from acquirium.transform_spec import FixedBucket, PythonFunction
    from acquirium.transforms import Declaration, Output, Selection

    window = FixedBucket(pd.Timedelta(1001, "ns"))
    with pytest.raises(ValueError, match="microsecond precision"):
        Declaration(name="precision", inputs={"in": Selection("SELECT ?stream WHERE {}")},
                    outputs={"mean": Output()}, function=PythonFunction("calculation.py", "0" * 64, "Mean"),
                    window=window)
    assert FixedBucket(delta(seconds=1)).to_dict()["width_ns"] == 10**9


def test_fixed_bucket_returns_timed_rows_and_defaults_untimed_outputs_to_the_anchor():
    window = {"kind": "fixed", "origin_ns": NS, "width_ns": 10_000}
    context = {**native_context(), "body_ns": (NS, NS + 10_000)}
    second = AT + timedelta(microseconds=1)
    frame = pl.DataFrame({"time": [AT, second], "value": [1.0, 2.0]})

    outputs = run(
        lambda inputs, context: {"timed": frame, "untimed": pl.DataFrame({"value": [3.0]}), "scalar": 4.0},
        {"timed": "numeric", "untimed": "numeric", "scalar": "numeric"},
        window=window, context=context,
    )
    assert outputs["timed"].select("time", "value").rows() == [(AT, 1.0), (second, 2.0)]
    assert outputs["untimed"].row(0) == (AT, 3.0, None)
    assert outputs["scalar"].row(0) == (AT, 4.0, None)
    with pytest.raises(ValueError, match="must supply timestamps"):
        run(lambda inputs, context: {"out": frame.drop("time")}, window=window, context=context)


def test_fixed_bucket_calculate_batch_attaches_escapement_batch_and_falls_back_on_conversion():
    from acquirium.transform_spec import FixedBucket

    class BatchCanonical(CanonicalTransform):
        window = FixedBucket("1h")

        def calculate(self, readings, context):
            return readings.select("time", "value", "text")

        def calculate_batch(self, readings, context):
            mean = pl.col("value").mean().over("window")
            sigma = pl.col("value").std(ddof=0).over("window")
            keep = pl.col("value").is_null() | ((pl.col("value") - mean).abs() <= 2 * sigma)
            return readings.filter(keep).select("window", "time", "value", "text")

    fn = f.calculation(
        BatchCanonical,
        {"kind": "fixed", "origin_ns": 0, "width_ns": 3_600_000_000_000},
        {"canonical": None},
        {"measurement": {"collection": False, "aliases": []}},
    )
    assert callable(getattr(fn, "__escapement_batch__", None))

    rows_df = pl.DataFrame({
        "window": pl.Series([0, 0, 0, 0, 0, 0, 0, 1], dtype=pl.UInt32),
        "role": ["measurement"] * 8,
        "stream": ["s0"] * 8,
        "time": pl.Series([NS + i * 1000 for i in range(7)] + [NS + 3_600_000_000_000], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
        "value": pl.Series([1.0, 1.0, 1.0, 1.0, 1.0, 100.0, None, None], dtype=pl.Float64),
        "text": pl.Series([None, None, None, None, None, None, "FAULT", "CAL"], dtype=pl.String),
    })
    windows_df = pl.DataFrame({
        "window": pl.Series([0, 1], dtype=pl.UInt32),
        "instance": ["s0", "s0"],
        "anchor": pl.Series([NS, NS + 3_600_000_000_000], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
        "anchor_ns": [NS, NS + 3_600_000_000_000],
        "body_start": pl.Series([NS, NS + 3_600_000_000_000], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
        "body_start_ns": [NS, NS + 3_600_000_000_000],
        "body_end": pl.Series([NS + 3_600_000_000_000, NS + 7_200_000_000_000], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
        "body_end_ns": [NS + 3_600_000_000_000, NS + 7_200_000_000_000],
    })
    inputs_plain = pl.DataFrame({"context": ['{"aliases":{}}', '{"aliases":{}}']})
    out = fn.__escapement_batch__(rows_df, windows_df, inputs_plain, {"template": "clean", "parameters": {}})
    canon = out["canonical"]
    assert canon.height == 7  # 5 ones + FAULT + CAL kept; outlier 100.0 removed
    assert 100.0 not in [v for v in canon["value"].to_list() if v is not None]
    assert [t for t in canon["text"].to_list() if t is not None] == ["FAULT", "CAL"]

    # Unit conversion bindings decline batching so per-window handles conversion.
    inputs_conv = pl.DataFrame({"context": ['{"aliases":{},"conversion":{"from_multiplier":"1"}}']})
    assert fn.__escapement_batch__(rows_df, windows_df, inputs_conv, {"template": "clean", "parameters": {}}) is NotImplemented

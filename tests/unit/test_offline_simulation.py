"""Independent calculations on notebook data, with no Acquirium service."""

from datetime import datetime, timedelta, timezone
import socket

import pandas as pd
import polars as pl
from polars.testing import assert_frame_equal
import pytest

import acquirium as aq
from acquirium.internals.timestamps import time_ns

HOUR = 3_600_000_000_000


class Echo(aq.Transform):
    """Expose each observation and the identity seen by calculate."""

    inputs = ("probe",)
    outputs = {"number": aq.Output(), "message": aq.Output(value_kind="text")}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        row = inputs["probe"].row(0, named=True)
        return {"number": row["value"], "message": row["text"] or row["stream"]}


def test_notebook_needs_no_network_capture_or_graph(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("offline trial tried to use a socket, capture a file or start an engine")

    monkeypatch.setattr(socket, "socket", forbidden)
    monkeypatch.setattr("acquirium.declarations.capture", forbidden)
    monkeypatch.setattr("acquirium.core.Core.__init__", forbidden)

    class Notebook(aq.Transform):
        inputs = ("a", "b")
        window = aq.Rolling(lookback="1h", step="1h", lookahead="1h")
        outputs = {"sum": aq.Output(), "where": aq.Output(value_kind="text")}

        def calculate(self, inputs, context):
            assert context["window_start"] == context["output_time"] - timedelta(hours=1)
            assert context["window_end"] == context["output_time"] + timedelta(hours=1, microseconds=1)
            factor = context["parameters"]["factors"].pop()
            return {"sum": factor * sum(frame["value"].sum() for frame in inputs.values()),
                    "where": context["scope"]}

    # Both endpoints count. The first reading is before the requested period.
    a = pl.DataFrame({"time": [-HOUR, 0], "value": [1, 2]})
    b = pl.DataFrame({"time": [HOUR, 2 * HOUR], "value": [4, 8]})
    params = {"factors": [2]}
    periods = [(0, 1), (HOUR, 2 * HOUR), (0, HOUR)]
    expected = Notebook.simulate(inputs={"a": a, "b": b}, parameters=params, ranges=[(0, 2 * HOUR)])
    assert expected["sum"]["value"].to_list() == [14, 28]
    assert expected["where"]["text"].to_list() == ["Notebook"] * 2
    assert params == {"factors": [2]}
    for left, right in ((a.to_pandas(), b), (a, b.to_pandas()), (a.to_pandas(), b.to_pandas())):
        result = Notebook.simulate(inputs={"a": left, "b": right}, parameters=params,
                                   ranges=periods, scope="urn:plant")
        assert_frame_equal(result["sum"], expected["sum"])
        assert result["where"]["text"].to_list() == ["urn:plant"] * 2


def test_utc_keys_are_compared_before_choosing_last_observation():
    when = datetime(2025, 3, 1, tzinfo=timezone.utc)
    data = pl.DataFrame({
        "stream": ["s"] * 3, "value": [4, 2, None], "text": [None, None, "fault"],
        "time": ["2025-03-01T01:00", "2025-03-01", "2025-02-28 17:00:00-07:00"],
    })
    result = Echo.simulate(inputs={"probe": data})
    assert result["message"]["time"].to_list() == [when, when + timedelta(hours=1)]
    assert result["message"]["text"].to_list() == ["fault", "s"]
    assert result["number"]["value"].to_list() == [4]
    assert result["number"]["time"].dtype == pl.Datetime("ns", "UTC")

    # The index may be named or unnamed, aware or naive. A real column wins.
    for zone in (None, "UTC", "America/Denver"):
        for index_name in (None, "clock"):
            index = pd.date_range("2025-03-01", freq="h", periods=2, tz=zone, name=index_name)
            data = pd.DataFrame({"value": [1, 2]}, index=index)
            output = Echo.simulate(inputs={"probe": data})
            assert output["number"]["time"].to_physical().to_list() == list(map(time_ns, index))
            assert output["message"]["text"].to_list() == ["probe", "probe"]
            assert "time" not in data
            data["time"] = [1000, 0]
            output = Echo.simulate(inputs={"probe": data})
            assert output["number"]["time"].to_physical().to_list() == [0, 1000]
            assert output["number"]["value"].to_list() == [2, 1]


class Sensors(aq.Transform):
    collection_inputs = ("sensors",)
    outputs = {"count": aq.Output(), "values": aq.Output(value_kind="text")}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        frame = inputs["sensors"]
        pairs = [f"{s}={v}" for s, v in frame.select("stream", "value").iter_rows()]
        return {"count": frame.height, "values": ",".join(pairs)}


def test_sparse_collections_keep_separate_clocks_and_last_correction():
    long = pl.DataFrame({
        "time": [1, 0, 0, 2, 2, 0], "stream": ["a", "b", "a", "b", "a", "a"],
        "value": [2, 4, 77, 5, 3, 1],
    })
    wide = pl.DataFrame({"time": [2, 0, 1, 0], "a": [3, 77, 2, 1], "b": [5, 4, None, None]})
    mapping = {"a": pl.DataFrame({"time": [0, 2, 1], "value": [1, 3, 2]}),
               "b": pd.DataFrame({"value": [4, 5]}, index=pd.to_datetime([0, 2], unit="ns"))}
    expected = Sensors.simulate(inputs={"sensors": long})
    assert expected["count"]["value"].item() == 5
    assert expected["values"]["text"].item() == "a=1.0,a=2.0,a=3.0,b=4.0,b=5.0"
    for data in (wide, wide.to_pandas(), long.to_pandas(), mapping):
        result = Sensors.simulate(inputs={"sensors": data})
        for port in expected:
            assert_frame_equal(result[port], expected[port])


@pytest.mark.parametrize("columns", [{"stream": ["a"]}, {"value": [1]}, {"text": [2], "a": [3]}, {}])
def test_ambiguous_wide_frames_suggest_explicit_alternatives(columns):
    with pytest.raises(ValueError, match="long frame.*dictionary"):
        Sensors.simulate(inputs={"sensors": pl.DataFrame({"time": [0], **columns})})


@pytest.mark.parametrize("inputs, problem", [
    ({}, "missing"),
    ({"probe": None, "extra": None}, "unknown"),
    ({"probe": "external_table"}, "DataFrame"),
    ({"probe": pd.DataFrame({"value": [1]})}, "DatetimeIndex"),
    ({"probe": pl.DataFrame({"time": [0]})}, "value"),
    ({"probe": pl.DataFrame({"time": [None], "value": [2]})}, "missing timestamp"),
    ({"probe": pl.DataFrame({"time": ["bad"], "text": ["bad"]})}, "invalid timestamp"),
    ({"probe": pl.DataFrame({"time": [0.5], "value": [1]})}, "UTC nanoseconds"),
    ({"probe": pl.DataFrame({"time": [0], "value": [1], "text": ["x"]})}, "only one"),
    ({"probe": pl.DataFrame({"time": [0, 0], "value": [1, 2], "stream": ["a", "b"]})}, "one stream"),
])
def test_inputs_are_checked_before_calculation(inputs, problem):
    with pytest.raises((ValueError, TypeError), match=problem):
        Echo.simulate(inputs=inputs)


@pytest.mark.parametrize("ranges", [[], [(1, 1)], [(1, 0), (None, None)], [("yesterday", None)], [1]])
def test_invalid_ranges_never_broaden_to_all_history(ranges):
    with pytest.raises(ValueError):
        Echo.simulate(inputs={"probe": pl.DataFrame({"time": [0], "value": [1]})}, ranges=ranges)


def test_sparse_grids_skip_gaps_and_return_typed_empty_ports():
    class Sparse(Echo):
        window = aq.Rolling(lookback="1us", step="2us", origin=-1000)

    data = pl.DataFrame({"time": [0, 1000, 10**18], "value": [1, 2, 3]})
    result = Sparse.simulate(inputs={"probe": data}, ranges=[(None, None)])
    assert result["number"]["time"].to_physical().to_list() == [1000, 10**18 + 1000]
    empty = Sparse.simulate(inputs={"probe": data}, ranges=[(1001, 10**18)])
    for port, frame in empty.items():
        assert_frame_equal(frame, result[port].clear())


def test_fixed_bucket_rows_keep_nanoseconds_and_must_belong_to_the_window():
    class Bucket(Echo):
        window = aq.FixedBucket("1h", origin=-1000)
        outputs = {"out": aq.Output()}

        def calculate(self, inputs, context):
            frame = inputs["probe"].select("time", "value")
            if context["parameters"].get("duplicate"):
                frame = pl.concat([frame, frame])
            return {"out": frame.with_columns(pl.col("time") + pl.duration(
                nanoseconds=context["parameters"].get("shift", 0), time_unit="ns"))}

    inputs = {"probe": pl.DataFrame({"time": [1, HOUR - 1001, HOUR - 1000], "value": [1, 2, 3]})}
    result = Bucket.simulate(inputs=inputs, ranges=[(-1000, 0)])
    assert result["out"]["time"].to_physical().to_list() == [1, HOUR - 1001]
    with pytest.raises(ValueError, match="two rows"):
        Bucket.simulate(inputs=inputs, parameters={"duplicate": True})
    with pytest.raises(ValueError, match="outside"):
        Bucket.simulate(inputs=inputs, parameters={"shift": 1})
    with pytest.raises(ValueError, match="microsecond precision"):
        Echo.simulate(inputs=inputs)


def test_reject_sequential_calculations_and_invalid_outputs(monkeypatch):
    class Sequential(Echo):
        def calculate(self, inputs, context, previous):
            pytest.fail("sequential calculation ran")

    class Bad(Echo):
        def calculate(self, inputs, context):
            return context["parameters"]

    inputs = {"probe": pl.DataFrame({"time": [0], "value": [1]})}
    with pytest.raises(ValueError, match="sequential"):
        Sequential.simulate(inputs=inputs)
    # A server proposal with an unresolved query still fails locally.
    query = aq.Query().entity("pump", alias="pump").measurement(alias="probe")
    proposal = Sequential(name="carry", inputs={"probe": query})
    client = aq.Acquirium(health_timeout=None)
    monkeypatch.setattr(aq.Query, "bind", lambda *args: pytest.fail("resolved a sequential trial"))
    with pytest.raises(ValueError, match="sequential"):
        client.simulate(proposal)
    client.client._http.close()
    with pytest.raises(ValueError, match="missing"):
        Bad.simulate(inputs=inputs)
    with pytest.raises(TypeError, match="must be a string"):
        Bad.simulate(inputs=inputs, parameters={"message": 1, "number": 1})
    with pytest.raises(ValueError, match="JSON"):
        Bad.simulate(inputs=inputs, parameters={"message": "x", "number": float("nan")})


def test_canonical_fixed_bucket_preserves_text_and_numeric_readings():
    class Clean(aq.CanonicalTransform):
        window = aq.FixedBucket("5m")

        def calculate(self, readings, context):
            return readings.select("time", "value", "text")

    rows = pl.DataFrame({"time": [0, 55], "value": [1.0, None], "text": [None, "fault"]})
    (result,) = Clean.simulate(inputs={"measurement": rows}).values()
    assert_frame_equal(result, rows.with_columns(pl.col("time").cast(pl.Datetime("ns", "UTC"))))
    # A missing numeric cell next to fault text can also be a NaN.
    with_nan = rows.with_columns(pl.col("value").fill_null(float("nan")))
    for data in (with_nan, with_nan.to_pandas(), pd.DataFrame({"time": [0, 55], "value": [1.0, "fault"]})):
        assert_frame_equal(Clean.simulate(inputs={"measurement": data})["canonical"], result)

    class MissingWindow(Clean):
        window = None

    with pytest.raises(TypeError, match="MissingWindow.window"):
        MissingWindow.simulate(inputs={"measurement": rows})


def test_invalid_middle_window_stops_before_later_observations():
    calls = []

    class Invalid(Echo):
        def calculate(self, inputs, context):
            calls.append(context["output_time"].hour)
            return {"number": float("inf") if calls[-1] == 1 else 0, "message": None}

    rows = pl.DataFrame({"time": [0, HOUR, 2 * HOUR], "value": [1.0, 2.0, 3.0]})
    with pytest.raises(ValueError, match="not finite") as exc:
        Invalid.simulate(inputs={"probe": rows}, scope="urn:a")
    assert calls == [0, 1]
    assert f"ranges=[({HOUR}, {HOUR + 1})]" in exc.value.__notes__[0]

"""Resample, align and reduce query results to changes through a local server."""

from datetime import datetime, timedelta, timezone

import pytest
from requests import HTTPError

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
NS = "urn:reductions#"
S223 = "http://data.ashrae.org/standard223#"


def at(minute):
    return T0 + timedelta(minutes=minute)


@pytest.fixture(scope="module")
def plant(own_acquirium):
    """Two pumps, each with a flow in L/s and a state in words, and one tank.

    The flow of the second pump was logged under another name until minute 20.
    The tank has a temperature in °F, which is annotated in °C, a level that is read
    every 20 minutes, and an alarm whose stream of numbers once has a fault code.
    """
    client = own_acquirium
    client.insert_graph(f"""
        <{NS}pump1> a <{NS}Pump> ; <{S223}hasProperty> <{NS}flow1>, <{NS}state1> .
        <{NS}pump2> a <{NS}Pump> ; <{S223}hasProperty> <{NS}flow2>, <{NS}state2> .
        <{NS}tank1> a <{NS}Tank> ; <{S223}hasProperty> <{NS}temperature>, <{NS}level>, <{NS}alarm> .
        <{NS}temperature> <http://qudt.org/schema/qudt/hasUnit> <http://qudt.org/vocab/unit/DEG_C> .
    """, source_id="reductions-model")

    def stream(name, point, rows, **options):
        client.register_streams([{"source_id": "reductions", "stream_name": name, "property_uri": NS + point, **options}])
        return client.insert_timeseries("reductions", name, [(at(minute), value) for minute, value in rows])

    stream("Flow 1", "flow1", [(1, 2.0), (4, 4.0), (12, 6.0), (31, 8.0)], unit="L-PER-SEC")
    stream("P2 Flow", "flow2", [(2, 1.0), (12, 3.0)], unit="L-PER-SEC")
    stream("Flow 2", "flow2", [(18, 5.0), (32, 7.0)], unit="L-PER-SEC")
    stream("State 1", "state1", [(0, "Run"), (5, "Run"), (12, "Off"), (30, "Off")], value_kind="text")
    stream("State 2", "state2", [(0, "Off"), (30, "Off")], value_kind="text")
    client.register_streams([{"source_id": "reductions", "stream_name": "Temperature", "property_uri": NS + "temperature"}])
    client.correct_unit(client.stream("reductions", "Temperature"), "DEG_F", relabel=True)
    client.insert_timeseries("reductions", "Temperature", [(at(1), 32.0), (at(4), 50.0), (at(31), 212.0)])
    stream("Level", "level", [(0, 0.0), (20, 20.0), (40, 40.0)])
    result = stream("Alarm", "alarm", [(0, 0), (10, 0), (12, "FAULT"), (13, "FAULT"), (20, 1), (30, 1)])
    client.wait(result["receipts"][-1])
    return client


def points(client, *names, entity="Tank", **bounds):
    """The data of the named points of a tank or pump, each under its own name as alias."""
    query = client.query().entity(NS + entity, alias="entity")
    for name in names:
        query = query.measurement(alias=name.rstrip("12"), uri=NS + name, frm="entity")
    return query.data(**bounds)


def rows(frame, *columns):
    """The rows of a frame with their time in minutes. Values are rounded, since °F to °C leaves tiny remainders."""
    return [(round((time - T0) / timedelta(minutes=1), 6), *(round(v, 6) if isinstance(v, float) else v for v in values))
            for time, *values in frame.select("time", *columns or ["value"]).iter_rows()]


def test_resample_averages_the_streams_of_a_point_as_one(plant):
    flow = points(plant, "flow2", entity="Pump")
    assert flow.stream_info().height == 2
    # From 0 to 20 minutes the pump had 1 and 3 under its first name and 5 under its second.
    # The mean is 3, and not that of the means 2 and 5.
    resampled = flow.resample("20m", label="left")
    assert rows(resampled["flow"]) == [(0, 3.0), (20, 7.0)]

    # The point now stands for both streams, and its statistics are still those of its readings.
    (point,) = resampled.stream_info().iter_rows(named=True)
    assert (point["stream_uri"], set(point["stream_name"].split(" + "))) == (NS + "flow2", {"P2 Flow", "Flow 2"})
    assert (resampled.total_rows, resampled.time_range) == (4, (at(2), at(32)))
    assert "2 rows" in repr(resampled) and "resampled every 20m" in repr(resampled)
    # The object that data() returned still has its readings.
    assert rows(flow["flow"]) == [(2, 1.0), (12, 3.0), (18, 5.0), (32, 7.0)]


def test_each_alias_can_have_its_own_aggregate(plant):
    d = points(plant, "level", "alarm")
    frame = d.resample("20m", {"level": "last", "alarm": "count"}, label="left").dataframe()
    # The fault codes of the alarm are not numbers, so they are not counted.
    assert rows(frame, *frame.columns[1:]) == [(0, 2, 0.0), (20, 2, 20.0), (40, None, 40.0)]
    assert [column.split("__")[0] for column in frame.columns] == ["time", "alarm", "level"]

    # Two aliases of one point can differ too.
    pump = plant.query().entity(uri=NS + "pump1", alias="pump")
    twice = pump.measurement(alias="low", uri=NS + "flow1").measurement(alias="high", uri=NS + "flow1", frm="pump")
    extremes = twice.data().resample("1h", {"low": "min", "high": "max"})
    assert (rows(extremes["low"]), rows(extremes["high"])) == ([(30, 2.0)], [(30, 8.0)])


def test_align_puts_every_alias_on_the_same_times(plant):
    d = points(plant, "level", "temperature", "alarm")
    aligned = d.align("10m", {"level": "interpolate", "temperature": "mean", "alarm": "last"},
                      fill={"level": None, "temperature": "ffill", "alarm": None})
    # The level lies on the line between its readings, and the temperature repeats its last one.
    assert rows(aligned["level"]) == [(0, 0.0), (10, 10.0), (20, 20.0), (30, 30.0), (40, 40.0)]
    assert rows(aligned["temperature"]) == [(0, 5.0), (10, 10.0), (20, 10.0), (30, 100.0), (40, 100.0)]
    assert rows(aligned["alarm"]) == [(0, 0.0), (10, 0.0), (20, 1.0), (30, 1.0), (40, None)]
    assert rows(aligned.latest("alarm")) == [(30, 1.0)]

    # A time at which nothing was read keeps its row in a table, for numbers and for words.
    for name, method, expected in (("flow1", "mean", [(0, 3.0), (10, 6.0), (20, None), (30, 8.0)]),
                                   ("state1", "last", [(0, "Run"), (10, "Off"), (20, None), (30, "Off")])):
        frame = points(plant, name, entity="Pump").align("10m", method).dataframe()
        assert rows(frame, *frame.columns[1:]) == expected


def test_the_groups_of_an_aligned_object_share_its_times(plant):
    # The first pump has a flow from 1 to 31 minutes, the second from 2 to 32.
    flows = plant.query().entity(NS + "Pump", alias="pump").measurement(alias="flow", unit="L-PER-SEC").data()
    groups = dict(flows.align("1m").by("pump"))
    assert set(groups) == {NS + "pump1", NS + "pump2"}
    for group in groups.values():
        assert [minute for minute, _ in rows(group["flow"])] == list(range(1, 33))
    # Without a shared grid each group has just its own buckets.
    groups = dict(flows.resample("1h", "count").by("pump"))
    assert {uri: rows(group["flow"]) for uri, group in groups.items()} == {
        NS + "pump1": [(30, 4.0)], NS + "pump2": [(30, 4.0)]}


def test_units_convert_as_if_every_reading_had_been_converted(plant):
    # 32, 50 and 212 °F are stored, which is 0, 10 and 100 in the °C of the point.
    d = points(plant, "temperature")
    assert rows(d.resample("30m", label="left")["temperature"]) == [(0, 5.0), (30, 100.0)]
    assert rows(d.convert_to("DEG_F").resample("30m", label="left")["temperature"]) == [(0, 41.0), (30, 212.0)]
    assert rows(d.resample("30m", label="left").convert_to("DEG_F")["temperature"]) == [(0, 41.0), (30, 212.0)]

    # A number to fill with is in the unit the object had when it was aligned.
    filled = d.align("15m", fill=0)
    assert rows(filled["temperature"]) == [(0, 5.0), (15, 0.0), (30, 100.0)]
    assert rows(filled.convert_to("DEG_F")["temperature"]) == [(0, 41.0), (15, 32.0), (30, 212.0)]
    assert rows(d.convert_to("DEG_F").align("15m", fill=0)["temperature"]) == [(0, 41.0), (15, 0.0), (30, 212.0)]

    # A number of readings has no unit. A sum of degrees depends on where the scale starts.
    count = d.convert_to("DEG_F").resample("30m", "count", label="left")
    assert (rows(count["temperature"]), count.units()) == ([(0, 2.0), (30, 1.0)], {"temperature": [None]})
    with pytest.raises(ValueError, match="number of readings, which has no unit"):
        count.convert_to("DEG_C")
    with pytest.raises(ValueError, match="cannot be converted .* whose zeros differ"):
        d.resample("30m", "sum")["temperature"]


def test_changes_keep_the_readings_where_the_value_became_another(plant):
    states = points(plant, "state1", entity="Pump").changes()
    assert rows(states["state"]) == [(0, "Run"), (12, "Off")]
    # The state now, and since when.
    assert rows(states.latest("state")) == [(12, "Off")]

    # The fault code shows between the numbers, unless only numbers are asked for.
    assert rows(points(plant, "alarm").changes().dataframe("narrow"), "value_numeric", "value_text") == [
        (0, 0.0, None), (12, None, "FAULT"), (20, 1.0, None)]
    assert rows(points(plant, "alarm", value_mode="numeric").changes()["alarm"]) == [(0, 0.0), (20, 1.0)]


def test_the_bounds_of_the_object_apply(plant):
    d = points(plant, "level", start=at(20), end=at(40), order="desc", limit=1)
    # The reading at 0 is outside, and of the two that remain only the newest bucket is asked for.
    assert rows(d.resample("20m", label="left")["level"]) == [(40, 40.0)]
    assert rows(points(plant, "level", start=at(5)).align("10m", fill="interpolate")["level"]) == [
        (20, 20.0), (30, 30.0), (40, 40.0)]


def test_align_takes_its_step_from_the_stream_read_most_often(plant):
    # The level is read every 20 minutes. The alarm has 10, 2, 1, 7 and 10 between its readings.
    assert "aligned every 20m" in repr(points(plant, "level").align())
    assert "aligned every 7m" in repr(points(plant, "level", "alarm").align())
    # The readings outside the object's bounds do not count, and one reading has no spacing.
    assert "aligned every 10m" in repr(points(plant, "level", "alarm", start=at(20)).align())
    with pytest.raises(ValueError, match="no stream with two readings .* pass every"):
        points(plant, "level", start=at(40)).align()


@pytest.mark.parametrize("call, error, message", [
    # Reducing twice would average averages.
    (lambda d: d.resample("10m").align("10m"), ValueError,
     "align.. needs the stored readings, but this object is resampled every 10m"),
    (lambda d: d.align("90s").resample("1h"), ValueError, "this object is aligned every 1m30s"),
    (lambda d: d.changes().changes(), ValueError, "this object is reduced to changes"),
    (lambda d: d.resample("10m", {"flow": "mean"}), KeyError, "Data alias 'flow' not found"),
    (lambda d: d.resample("10m", {"level": "mean"}), ValueError, "agg must name every data alias; 'alarm' not given"),
    (lambda d: d.resample("10m", "average"), ValueError, "agg must be one of mean"),
    (lambda d: d.align("10m", fill="linear"), ValueError, "fill must be one of ffill, interpolate"),
])
def test_what_cannot_be_reduced_is_refused_with_the_reason(plant, call, error, message):
    with pytest.raises(error, match=message):
        call(points(plant, "level", "alarm"))


def test_words_have_no_mean(plant):
    # Only the server knows which streams hold words. Its message says which alias it is about.
    states = points(plant, "state1", entity="Pump")
    with pytest.raises(HTTPError, match="state <urn:reductions#state1> is read as text: agg='mean' needs numbers"):
        states.resample("10m")["state"]
    with pytest.raises(ValueError, match="fill=0 needs numbers and alias 'state' has text"):
        states.align("10m", "last", fill=0)["state"]

"""Check resampling and alignment on readings small enough to work out by hand."""

import polars as pl
import pytest

from acquirium import reductions
from acquirium.reductions import AGGREGATES, Align, Changes, Resample, reduce_streams

SECOND = 10**9


def readings(*rows):
    """One page of (seconds, value) readings."""
    return pl.DataFrame({
        "ts": pl.Series([round(second * SECOND) for second, _ in rows], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
        "value": [value for _, value in rows],
    })


def reduce_all(streams, how):
    """Reduce every stream of a ``{name: pages}`` dictionary with the same ``how``."""
    return reduce_streams(streams.items(), dict.fromkeys(streams, how))


def reduced(page, how):
    """The (seconds, value) rows of one stream after ``how``."""
    frame = reduce_all({"s": [page]}, how)["s"]
    return [(ns / SECOND, value) for ns, value in zip(frame["ts"].cast(pl.Int64), frame["value"])]


# Two readings in the first ten seconds, one in the second, none in the third, one in the fourth.
FLOW = readings((3, 1.0), (7, 2.0), (12, 4.0), (31, 8.0))


def test_a_label_names_the_bucket_and_never_changes_its_value():
    # The buckets are 0-10, 10-20 and 30-40. The empty one between them has no row.
    assert reduced(FLOW, Resample("10s", label="left")) == [(0, 1.5), (10, 4.0), (30, 8.0)]
    assert reduced(FLOW, Resample("10s", label="right")) == [(10, 1.5), (20, 4.0), (40, 8.0)]
    assert reduced(FLOW, Resample("10s")) == [(5, 1.5), (15, 4.0), (35, 8.0)]

    # A reading on an edge belongs to the later bucket, also before the epoch.
    assert reduced(readings((-10, 1.0), (0, 2.0), (10, 3.0)), Resample("10s", label="left")) == [
        (-10, 1.0), (0, 2.0), (10, 3.0)]


def test_a_shifted_origin_moves_the_buckets_and_empty_ones_only_show_when_aligned():
    # With an origin of 5 s the buckets are -5-5, 5-15, 15-25 and 25-35. Nothing was
    # read from 15 to 25, so resample has no row at 15 and align has an empty one.
    assert reduced(FLOW, Resample("10s", origin=5 * SECOND, label="left")) == [(-5, 1.0), (5, 3.0), (25, 8.0)]
    assert reduced(FLOW, Align("10s", origin=5 * SECOND, label="left")) == [
        (-5, 1.0), (5, 3.0), (15, None), (25, 8.0)]


@pytest.mark.parametrize("how", [Resample, Align])
def test_an_origin_can_be_any_time_on_the_grid(how):
    # Both are whole steps away from 5 s. The second is 285 years before the epoch, near the
    # earliest time that can be stored.
    for origin in (35 * SECOND, (5 - 9 * 10**9) * SECOND):
        assert reduced(FLOW, how("10s", origin=origin)) == reduced(FLOW, how("10s", origin=5 * SECOND))


def test_align_takes_the_readings_around_each_grid_time():
    # Every label keeps the grid at 0, 10, 20 ... and chooses which readings belong to it.
    # Around 0 is -5 to 5, so the reading at 7 s counts for 10 and not for 0.
    assert reduced(FLOW, Align("10s")) == [(0, 1.0), (10, 3.0), (20, None), (30, 8.0)]
    assert reduced(FLOW, Align("10s", label="left")) == [(0, 1.5), (10, 4.0), (20, None), (30, 8.0)]
    assert reduced(FLOW, Align("10s", label="right")) == [(10, 1.5), (20, 4.0), (30, None), (40, 8.0)]


@pytest.mark.parametrize("fill, expected", [
    (None, None),
    # The last reading before 10 s is the 3 at 8 s.
    ("ffill", 3.0),
    # On the line from the 3 at 8 s to the 9 at 25 s. Going by the averages of the
    # buckets, 2 and 9, would give 5.5.
    ("interpolate", 3 + (9 - 3) * (10 - 8) / (25 - 8)),
    (0, 0.0),
])
def test_an_empty_grid_time_is_filled_from_readings_and_not_from_averages(fill, expected):
    # Two readings in the first bucket, none in the second, one in the third.
    page = readings((2, 1.0), (8, 3.0), (25, 9.0))
    assert reduced(page, Align("10s", label="left", fill=fill)) == [(0, 2.0), (10, expected), (20, 9.0)]


@pytest.mark.parametrize("fill", ["ffill", "interpolate"])
def test_a_reading_exactly_at_an_empty_grid_time_is_its_value(fill):
    # With label="right" the step that ends at 20 s has no readings, since the one at 20 s
    # belongs to the next step. It is still what the stream read at 20 s, also where it is
    # the first reading of its stream and only another stream has an earlier grid time.
    streams = {"both": [readings((5, 1.0), (20, 7.0))], "late": [readings((20, 7.0), (31, 8.0))],
               "early": [readings((5, 1.0))]}
    frames = reduce_all(streams, Align("10s", label="right", fill=fill))
    assert frames["both"]["value"].to_list()[:2] == [1.0, 7.0]
    assert frames["late"]["value"].to_list()[:2] == [None, 7.0]


def test_a_stream_slower_than_the_grid_can_be_interpolated_at_every_grid_time():
    # A tank level every 20 s or so, wanted every 5 s. The reading at 19 s is near the grid
    # time 20 but not on it, so an aggregate would move it there. The line does not.
    level = readings((0, 0.0), (19, 19.0), (40, 40.0))
    assert reduced(level, Align("5s", fill="interpolate"))[4] == (20, 19.0)
    line = reduced(level, Align("5s", agg="interpolate"))
    assert line == [(second, pytest.approx(second)) for second in range(0, 45, 5)]


def test_aligned_streams_share_their_grid_times():
    # The second stream starts later and stops earlier than the first; the third has no readings.
    streams = {
        "long": [readings((0, 1.0), (10, 2.0), (20, 3.0), (30, 4.0), (40, 5.0))],
        "short": [readings((11, 7.0), (28, 9.0))],
        "silent": [readings().with_columns(pl.col("value").cast(pl.Float64))],
    }

    def values(fill):
        """The values of each stream, after checking that the times are the same."""
        frames = reduce_all(streams, Align("10s", fill=fill))
        assert all(frame["ts"].equals(frames["long"]["ts"]) for frame in frames.values())
        return {name: frame["value"].to_list() for name, frame in frames.items()}

    # A line needs a reading on both sides. The last reading can be repeated after it, but nothing
    # can be said about the time before the first one. A number goes everywhere.
    assert values("interpolate")["short"] == [None, 7.0, pytest.approx(7 + 2 * 9 / 17), 9.0, None]
    assert values("ffill")["short"] == [None, 7.0, 7.0, 9.0, 9.0]
    assert values(0) == {"long": [1.0, 2.0, 3.0, 4.0, 5.0], "short": [0.0, 7.0, 0.0, 9.0, 0.0], "silent": [0.0] * 5}


def test_streams_on_one_grid_can_each_have_their_own_method():
    # The flow is averaged. The tank is read less often than the grid, so it follows the
    # line between its readings. Nothing was read for the valve, which still gets a frame.
    streams = [("flow", [readings((8, 1.0), (12, 3.0), (20, 5.0))]), ("tank", [readings((5, 5.0), (25, 25.0))])]
    how = {"valve": Align("10s", fill=0), "tank": Align("10s", "interpolate"), "flow": Align("10s")}
    frames = reduce_streams(streams, how)
    assert {name: frame["value"].to_list() for name, frame in frames.items()} == {
        "valve": [0.0, 0.0, 0.0], "tank": [10.0, 20.0, None], "flow": [2.0, 5.0, None]}
    assert list(frames) == list(how)

    # Methods can differ, grids cannot.
    for other in (Align("5s"), Align("10s", origin=1), Resample("10s")):
        with pytest.raises(ValueError, match="must share every and origin"):
            reduce_streams([], {"a": Align("10s"), "b": other})


@pytest.mark.parametrize("agg, number, text", [
    ("mean", 2.8, None), ("min", 1.0, None), ("max", 6.0, None), ("sum", 14.0, None), ("median", 3.0, None),
    ("count", 5.0, 5.0), ("first", 3.0, "Run"), ("last", 1.0, "Off"),
    # 3 and 1 are both read twice, as are Run and Off: the smaller one counts.
    ("mode", 1.0, "Off"),
    # The middle is at 5 s. The readings at 4 s and 6 s are equally close: the earlier one counts.
    ("closest", 6.0, "Idle"),
])
def test_every_aggregate_reduces_numbers_and_those_that_can_reduce_text(agg, number, text):
    seconds = (0, 4, 6, 8, 9)
    numbers = readings(*zip(seconds, (3.0, 6.0, 1.0, 3.0, 1.0)))
    assert reduced(numbers, Resample("10s", agg)) == [(5, pytest.approx(number))]

    states = readings(*zip(seconds, ("Run", "Idle", "Off", "Run", "Off")))
    if text is None:
        with pytest.raises(ValueError, match="needs numbers"):
            Resample("10s", agg).check_text()
    else:
        Resample("10s", agg).check_text()
        assert reduced(states, Resample("10s", agg)) == [(5, text)]


def test_changes_keep_the_first_reading_and_each_different_one():
    # Going back to an earlier value is a change too. The gap before 90 s is not.
    pump = readings((0, "Run"), (5, "Run"), (9, "Off"), (12, "Run"), (90, "Run"))
    assert reduced(pump, Changes()) == [(0, "Run"), (9, "Off"), (12, "Run")]
    assert reduced(readings((0, 0.0), (5, 0.0), (9, 1.0), (12, 1.0)), Changes()) == [(0, 0.0), (9, 1.0)]

    # A sensor that gives a fault code between its numbers changed twice there. The text "1" is
    # not the number 1.
    seconds = readings(*((second, None) for second in range(6))).select("ts")
    mixed = seconds.with_columns(number=pl.Series([1.0, 1.0, None, None, 1.0, None]),
                                 text=pl.Series([None, None, "FAULT", "FAULT", None, "1"]))
    frame = reduce_all({"s": [mixed]}, Changes())["s"]
    assert frame.equals(mixed[[0, 2, 4, 5]])

    # A stream without readings has no changes.
    assert reduce_streams([], {"s": Changes()})["s"].is_empty()


@pytest.mark.parametrize("how", [
    Changes(),
    *(Resample("10s", agg) for agg in AGGREGATES),
    Align("7s", "median", origin=3 * SECOND, fill="interpolate"),
    Align("4s", "interpolate", label="right"),
], ids=str)
def test_where_a_page_ends_has_no_effect(how):
    # Buckets of several readings, a gap, and a bucket that spans several pages.
    page = readings(*((second, float(second % 5)) for second in (*range(0, 23), 47, 48, *range(50, 60))))
    whole = reduce_all({"s": [page]}, how)["s"]
    for size in (1, 2, 7, 34):
        pages = [page.slice(start, size) for start in range(0, page.height, size)]
        assert reduce_all({"s": [page.head(0), *pages]}, how)["s"].equals(whole)


@pytest.mark.parametrize("make, message", [
    (lambda: Resample("0s"), "every must be a positive duration"),
    (lambda: Resample("5 m"), "every must be a duration"),
    (lambda: Resample("36501d"), "every must be at most 36500d"),
    (lambda: Resample("1h", "average"), "agg must be one of mean"),
    (lambda: Resample("1h", label="middle"), "label must be one of left, center, right"),
    (lambda: Resample("1h", origin="yesterday"), "invalid timestamp"),
    (lambda: Resample("1h", "interpolate"), "use align"),
    (lambda: Align("1h", fill="linear"), "fill must be one of ffill, interpolate"),
    (lambda: Align("1h", fill=float("nan")), "fill must be a finite number"),
    # One reading says nothing about the sum or the number of many.
    (lambda: Align("1h", "sum", fill="ffill"), "cannot be filled from single readings"),
    (lambda: Align("1h", "count", fill="interpolate"), "cannot be filled from single readings"),
    (lambda: Align("1h", "last", fill="interpolate").check_text(), "text allows ffill or None"),
])
def test_what_cannot_be_computed_is_refused_with_the_reason(make, message):
    with pytest.raises(ValueError, match=message):
        make()


def test_a_grid_too_fine_for_its_range_is_refused(monkeypatch):
    monkeypatch.setattr(reductions, "MAX_GRID_TIMES", 100)
    assert len(reduced(readings((0, 1.0), (99, 2.0)), Align("1s", label="left"))) == 100
    with pytest.raises(ValueError, match="101 grid times over this range, more than 100"):
        reduced(readings((0, 1.0), (100, 2.0)), Align("1s", label="left"))

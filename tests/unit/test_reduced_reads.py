"""Read streams as buckets, on shared grid times or as changes with ``reduce`` in ``POST /timeseries``."""

from datetime import datetime, timedelta, timezone

import polars as pl
import pytest

from acquirium.internals.models import compute_stream_uri
from tests.epoch_helpers import epoch_server

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
FLOW, TANK, PUMP, SPARE = (str(compute_stream_uri("plant", name)) for name in ("flow", "tank", "pump", "spare"))
# The flow also has a point, which names the same stream.
FLOW_POINT = "urn:plant:flow"


def at(minute):
    return T0 + timedelta(minutes=minute)


@pytest.fixture(scope="module")
def plant(tmp_path_factory):
    """A server with a flow that is read often, a tank level that is read rarely and once
    gave a fault code, a pump state in words, and a spare stream without readings."""
    # Batches of two rows make every longer result cross several of them.
    with epoch_server(tmp_path_factory.mktemp("plant"), read_batch_size=2) as (manager, http, client):
        client.register_streams([
            {"source_id": "plant", "stream_name": "flow", "property_uri": FLOW_POINT},
            {"source_id": "plant", "stream_name": "tank"},
            {"source_id": "plant", "stream_name": "pump", "value_kind": "text"},
            {"source_id": "plant", "stream_name": "spare"},
        ])
        for name, rows in {
            "flow": [(1, 1.0), (4, 3.0), (12, 5.0), (18, 7.0), (31, 9.0)],
            "tank": [(0, 0.0), (25, 50.0), (27, "FAULT"), (40, 80.0)],
            "pump": [(2, "Run"), (8, "Run"), (9, "Off"), (33, "Run")],
        }.items():
            result = client.insert_timeseries("plant", name, [(at(minute), value) for minute, value in rows])
        client.wait(result["receipts"][-1])
        yield http, client


def ask(http, uris, reduce, **fields):
    """The response to one request, with a mean of ten minutes unless ``reduce`` says otherwise."""
    if reduce.get("kind") != "changes":
        reduce = {"kind": "resample", "every": "10m", **reduce}
    return http.post("/timeseries", json={"uris": uris, "reduce": reduce, **fields})


def read(http, uris, reduce, **fields):
    """The (minute, number or text) rows of each URI, in the order the server sent them."""
    response = ask(http, uris, reduce, **fields)
    assert response.status_code == 200, response.text
    frame = pl.read_ipc_stream(response.content)
    assert frame.schema == {"ts": pl.Datetime("ns", "UTC"), "uri": pl.String, "number": pl.Float64, "text": pl.String}
    rows = {}
    for ts, uri, number, text in frame.iter_rows():
        assert number is None or text is None
        rows.setdefault(uri, []).append(((ts - T0) / timedelta(minutes=1), text if number is None else number))
    return rows


def test_resample_gives_one_value_per_bucket_for_each_stream(plant):
    http, _ = plant
    # The fault code is not a number, so the mean of the tank leaves it out. The buckets
    # without readings have no row, and the spare stream has none at all.
    rows = read(http, [TANK, SPARE, FLOW], {"label": "left"})
    assert rows == {TANK: [(0, 0.0), (20, 50.0), (40, 80.0)], FLOW: [(0, 2.0), (10, 6.0), (30, 9.0)]}
    assert list(rows) == [TANK, FLOW]  # as asked for, not by name

    # A stream of words has the state it was in most often. The fault codes of a stream of
    # numbers can be read as words too.
    assert read(http, [PUMP], {"agg": "mode"}) == {PUMP: [(5, "Run"), (35, "Run")]}
    assert read(http, [TANK], {"agg": "last"}, value_mode="text") == {TANK: [(25, "FAULT")]}
    assert read(http, [PUMP, TANK], {"agg": "count"}) == {PUMP: [(5, 3.0), (35, 1.0)],
                                                         TANK: [(5, 1.0), (25, 1.0), (45, 1.0)]}

    # Without any reading there is no row, but the columns are still there.
    assert read(http, [SPARE, "urn:never:written"], {}) == {}


def test_align_gives_every_stream_the_same_times(plant):
    http, _ = plant
    # The flow is averaged around each grid time and the pump keeps its last state. The tank is
    # read less often than the grid, so it follows the line between its readings.
    rows = read(http, [FLOW, TANK, PUMP, SPARE], {
        "kind": "align", "agg": {FLOW: "mean", TANK: "interpolate", PUMP: "last", SPARE: "mean"},
        "fill": {FLOW: "interpolate", TANK: None, PUMP: "ffill", SPARE: None},
    })
    assert rows == {
        FLOW: [(0, 2.0), (10, 5.0), (20, 7.0), (30, 9.0), (40, None)],
        TANK: [(0, 0.0), (10, 20.0), (20, 40.0), (30, 60.0), (40, 80.0)],
        PUMP: [(0, "Run"), (10, "Off"), (20, "Off"), (30, "Run"), (40, "Run")],
        SPARE: [(minute, None) for minute in (0, 10, 20, 30, 40)],
    }


def test_changes_leave_out_the_readings_that_repeat_the_one_before(plant):
    http, _ = plant
    changes = {"kind": "changes"}
    assert read(http, [PUMP, SPARE], changes) == {PUMP: [(2, "Run"), (9, "Off"), (33, "Run")]}
    # The state now, and since when.
    assert read(http, [PUMP], changes, order="desc", limit=1) == {PUMP: [(33, "Run")]}
    # The range starts with a reading, whatever the state was before it.
    assert read(http, [PUMP], changes, start=at(5).isoformat()) == {PUMP: [(8, "Run"), (9, "Off"), (33, "Run")]}

    # The tank is a stream of numbers, so its fault code is only seen when asked for.
    assert read(http, [TANK], changes) == {TANK: [(0, 0.0), (25, 50.0), (40, 80.0)]}
    assert read(http, [TANK], changes, value_mode="typed") == {TANK: [(0, 0.0), (25, 50.0), (27, "FAULT"), (40, 80.0)]}


def test_two_names_of_one_stream_can_be_reduced_differently(plant):
    http, _ = plant
    rows = read(http, [FLOW, FLOW_POINT, FLOW], {"every": "1h", "label": "left", "agg": {FLOW: "min", FLOW_POINT: "max"}})
    assert rows == {FLOW: [(0, 1.0)], FLOW_POINT: [(0, 9.0)]}


def test_limit_and_order_apply_to_the_reduced_rows(plant):
    http, _ = plant
    # The newest bucket of each stream, still made of all its readings. The means of the flow
    # are 2, 6 and 9, and its bucket from 10 to 20 minutes has two readings.
    newest = {"order": "desc", "limit": 2}
    assert read(http, [FLOW, TANK], {"label": "left"}, **newest) == {FLOW: [(30, 9.0), (10, 6.0)],
                                                                    TANK: [(40, 80.0), (20, 50.0)]}
    assert read(http, [FLOW], {"label": "left"}, limit=1) == {FLOW: [(0, 2.0)]}
    assert read(http, [FLOW], {}, limit=0) == {}


def test_readings_outside_the_range_are_never_used(plant):
    http, _ = plant
    # The range takes the flow at 12 and 18 minutes. The reading at 4 minutes is not used to
    # fill the first grid time, nor is the one at 31, where the range ends.
    align = {"kind": "align", "every": "5m", "label": "left", "fill": "interpolate"}
    expected = {FLOW: [(10, 5.0), (15, 7.0)]}
    assert read(http, [FLOW], align, start=at(5).isoformat(), end=at(31).isoformat()) == expected
    nanoseconds = {f"{name}_ns": int(at(minute).timestamp()) * 10**9 for name, minute in (("start", 5), ("end", 31))}
    assert read(http, [FLOW], align, **nanoseconds) == expected


def test_a_correction_changes_the_value_from_its_epoch_on(plant):
    http, client = plant
    client.register_streams([{"source_id": "plant", "stream_name": "corrected"}])
    before = client.client.engine_snapshot()["epoch"]
    receipt, = client.insert_timeseries("plant", "corrected", [(at(1), 1.0), (at(2), 3.0)])["receipts"]
    first = client.wait(receipt)["epoch"]
    receipt, = client.insert_timeseries("plant", "corrected", [(at(2), 5.0)])["receipts"]

    uri = str(compute_stream_uri("plant", "corrected"))
    assert read(http, [uri], {}, epoch=before) == {}
    # The new request is read as soon as it is asked for with `after`.
    assert read(http, [uri], {}, after=receipt["sequence"]) == {uri: [(5, 3.0)]}
    assert read(http, [uri], {}, epoch=first) == {uri: [(5, 2.0)]}


@pytest.mark.parametrize("uris, reduce, fields, status, message", [
    ([FLOW], {"agg": "average"}, {}, 400, "agg must be one of mean"),
    ([FLOW], {"every": "0s"}, {}, 400, "every must be a positive duration"),
    ([FLOW], {"agg": "interpolate"}, {}, 400, "use align"),
    # Words have no mean. The message says which stream has them.
    ([FLOW, PUMP], {}, {}, 400, f"{PUMP} is read as text: agg='mean' needs numbers"),
    ([FLOW, PUMP], {"agg": {FLOW: "mean"}}, {}, 400, f"agg must name every requested URI and no other: {PUMP}"),
    ([FLOW], {"kind": "align", "fill": {FLOW: 0, TANK: 0}}, {}, 400, f"fill must name every requested URI and no other: {TANK}"),
    ([FLOW], {}, {"value_mode": "typed"}, 400, "mixes numbers and text"),
    ([FLOW], {"kind": "changes"}, {"value_mode": "coalesce"}, 400, "mixes numbers and text"),
    ([FLOW], {}, {"start": at(2).isoformat(), "end": at(1).isoformat()}, 400, "start must not exceed end"),
    # A field that does not exist, or does not apply, is not passed over in silence.
    ([FLOW], {"fill": 0}, {}, 422, "fill"),
    ([FLOW], {"kind": "changes", "every": "1h"}, {}, 422, "every"),
    ([FLOW], {}, {"every": "5m"}, 422, "every"),
    ([FLOW], {}, {"limit": -1}, 400, "limit must be nonnegative"),
    ([FLOW], {}, {"order": "newest"}, 400, "order must be"),
    ([FLOW], {"kind": "align", "fill": True}, {}, 422, "fill"),
    ([FLOW], {"kind": "downsample"}, {}, 422, "downsample"),
    ([], {}, {}, 422, "uris"),
])
def test_a_request_that_cannot_be_answered_says_why(plant, uris, reduce, fields, status, message):
    http, _ = plant
    response = ask(http, uris, reduce, **fields)
    assert (response.status_code, message in str(response.json()["detail"])) == (status, True), response.text

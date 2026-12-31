"""Read a point whose readings changed stream, as when a column of a log file is renamed."""

from datetime import datetime, timedelta, timezone

import polars as pl
import pytest

from acquirium.internals.models import compute_stream_uri
from tests.epoch_helpers import epoch_server

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
OLD, NEW = (str(compute_stream_uri("plant", name)) for name in ("Pressure (psi)", "Effluent Pressure (psi)"))
PRESSURE = "urn:plant:pressure"
# The readings of the pressure by minute, whichever stream has them. Both were read at 20
# minutes, where the new name counts.
HISTORY = [(0, 1.0), (10, 2.0), (20, 30.0), (25, 4.0), (30, 5.0), (40, 6.0)]


def at(minute):
    return T0 + timedelta(minutes=minute)


@pytest.fixture(scope="module")
def plant(tmp_path_factory):
    """A server with one pressure under an old and a new name, whose readings overlap for a while."""
    with epoch_server(tmp_path_factory.mktemp("plant"), read_batch_size=2) as (manager, http, client):
        client.register_streams([
            {"source_id": "plant", "stream_name": name, "property_uri": PRESSURE, "unit": "PSI"}
            for name in ("Pressure (psi)", "Effluent Pressure (psi)", "Pressure, never logged")
        ])
        client.insert_timeseries("plant", "Pressure (psi)", [(at(0), 1.0), (at(10), 2.0), (at(20), 3.0), (at(25), 4.0)])
        result = client.insert_timeseries("plant", "Effluent Pressure (psi)", [(at(20), 30.0), (at(30), 5.0), (at(40), 6.0)])
        client.wait(result["receipts"][-1])
        yield manager, http, client


def minutes(frame, column="value"):
    """The (minute, value) rows of a frame, in the order the server sent them."""
    return [((ts - T0) / timedelta(minutes=1), value) for ts, value in zip(frame["ts"], frame[column])]


def test_a_renamed_point_reads_as_one_history(plant):
    _, http, client = plant
    frame = client.client.timeseries_df(PRESSURE)
    assert minutes(frame) == HISTORY
    # Each row still says which stream it came from.
    assert frame["uri"].to_list() == [OLD, OLD, NEW, OLD, NEW, NEW]

    # Read with other streams, the point has the same rows under its own URI.
    group = client.client.timeseries_df_many([OLD, PRESSURE])
    assert minutes(group.filter(pl.col("uri") == PRESSURE), "number") == HISTORY
    assert minutes(group.filter(pl.col("uri") == OLD), "number") == [(0, 1.0), (10, 2.0), (20, 3.0), (25, 4.0)]

    # Bounds, order and limit apply to the history and not to each stream.
    assert minutes(client.client.timeseries_df(PRESSURE, order="desc", limit=4)) == HISTORY[:1:-1]
    assert minutes(client.client.timeseries_df(PRESSURE, limit=3)) == HISTORY[:3]
    assert minutes(client.client.timeseries_df(PRESSURE, start=at(10), end=at(30))) == HISTORY[1:4]
    assert client.client.timeseries_df(PRESSURE, start=at(50)).is_empty()

    # Both readings at 20 minutes are stored, so both are counted.
    info = client.client.timeseries_info_batch([PRESSURE])[PRESSURE]
    assert (info.row_count, info.earliest, info.latest) == (7, at(0), at(40))


def test_a_renamed_point_is_reduced_from_its_whole_history(plant):
    _, http, _ = plant

    def reduced(reduce):
        response = http.post("/timeseries", json={"uris": [PRESSURE], "reduce": reduce})
        assert response.status_code == 200, response.text
        return minutes(pl.read_ipc_stream(response.content), "number")

    # From 20 to 30 minutes the new stream has a reading at 20 and the old one at 25.
    assert reduced({"kind": "resample", "every": "10m", "label": "left"}) == [
        (0, 1.0), (10, 2.0), (20, 17.0), (30, 5.0), (40, 6.0)]
    # At 35 minutes, on the line between two readings of the new stream. At 5, of the old one.
    aligned = dict(reduced({"kind": "align", "every": "5m", "agg": "interpolate"}))
    assert (aligned[5], aligned[35]) == (1.5, 5.5)


def test_a_request_can_state_the_streams_of_a_name(plant):
    _, http, _ = plant

    def read(streams, uris=(PRESSURE, "old only")):
        response = http.post("/timeseries", json={"uris": uris, "streams": streams, "reduce": {
            "kind": "resample", "every": "1h", "agg": "count"}})
        if response.status_code != 200:
            return response.status_code, str(response.json()["detail"])
        frame = pl.read_ipc_stream(response.content)
        return dict(zip(frame["uri"], frame["number"]))

    # Any name can stand for a stream. The point keeps its own streams unless they are stated.
    assert read({"old only": [OLD]}) == {PRESSURE: 6.0, "old only": 4.0}
    assert read({"old only": [OLD], PRESSURE: [NEW]}) == {PRESSURE: 3.0, "old only": 4.0}
    # A stated name that is not asked for is a mistake, and so is one without streams.
    assert read({"other": [OLD]}) == (400, "streams must only name requested uris, not other")
    assert read({PRESSURE: []})[0] == 422


def test_a_name_that_must_be_one_stream_is_still_refused(plant):
    manager, _, _ = plant
    with pytest.raises(ValueError, match="multiple references; select an explicit stream_uri"):
        manager.resolve_storage_keys([PRESSURE])


@pytest.mark.parametrize("first, second, message", [
    ({"unit": "DEG_C"}, {"unit": "DEG_F"}, "streams in different units"),
    ({"value_kind": "numeric"}, {"value_kind": "text"}, "streams of numbers and of text"),
])
def test_streams_that_cannot_share_a_column_are_not_mixed(plant, first, second, message):
    _, http, client = plant
    point = f"urn:plant:mixed:{next(iter(first))}"
    names = [f"{point} {i}" for i in (1, 2)]
    client.register_streams([
        {"source_id": "plant", "stream_name": name, "property_uri": point, **options}
        for name, options in zip(names, (first, second))
    ])
    receipt, = client.insert_timeseries("plant", names[0], [(at(0), 1.0)])["receipts"]
    client.wait(receipt)
    for response in (http.get("/timeseries", params={"uri": point}), http.post("/timeseries", json={"uris": [point]})):
        assert (response.status_code, message in response.json()["detail"]) == (400, True), response.text
    # Each stream can be read by its own URI.
    assert minutes(client.client.timeseries_df(str(compute_stream_uri("plant", names[0])))) == [(0, 1.0)]

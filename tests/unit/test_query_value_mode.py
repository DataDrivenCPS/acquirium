from __future__ import annotations

from datetime import datetime, timezone

import polars as pl
import pytest

from acquirium.Client.data_object import BindingInfo, DataObject
from acquirium.Client.query_graph import QueryGraph


class RecordingClient:
    def __init__(self) -> None:
        self.calls = []

    def engine_snapshot(self):
        return {"epoch": 7}

    def timeseries_df_many(self, uris, **kwargs):
        self.calls.append((uris, kwargs))
        numeric = kwargs["value_mode"] == "numeric"
        return pl.DataFrame(
            {
                "ts": [datetime(2026, 1, 1, tzinfo=timezone.utc)] * len(uris),
                "uri": uris,
                "number": pl.Series([21.5 if numeric else None] * len(uris), dtype=pl.Float64),
                "text": pl.Series([None if numeric else "Manual Control"] * len(uris), dtype=pl.String),
            }
        )


@pytest.mark.parametrize(("mode", "column", "value"), [
    ("numeric", "value_numeric", 21.5),
    ("coalesce", "value_text", "Manual Control"),
])
def test_data_object_passes_value_mode_to_timeseries_client(mode, column, value):
    client = RecordingClient()
    data = DataObject(
        _bindings=[
            BindingInfo(
                nid=1,
                property_uri="urn:point:1",
                stream_uri="urn:ref:1",
                alias="mode",
                entity_contexts=[{}],
                row_count=1,
            )
        ],
        _entity_columns=[],
        _query_graph=QueryGraph(),
        _client=client,
        _query_params={
            "start": None,
            "end": None,
            "limit": None,
            "order": "asc",
            "cast_value": None,
            "value_mode": mode,
        },
    )

    df = data.dataframe(shape="narrow")

    assert df[column].to_list() == [value]
    assert client.calls[0][1]["value_mode"] == mode
    assert client.calls[0][1]["epoch"] == 7


def test_a_bad_value_mode_is_rejected_before_the_request():
    from acquirium.Client.client import AcquiriumClient

    client = AcquiriumClient.__new__(AcquiriumClient)  # no server: nothing may be sent
    with pytest.raises(ValueError, match="value_mode must be"):
        client.timeseries_df("urn:ref:1", value_mode="x")


def test_the_server_answers_400_to_a_bad_value_mode(monkeypatch):
    import pytest
    from fastapi import HTTPException

    from acquirium.Server import app as module

    class Manager:
        def timeseries_batch(self, **kwargs):  # lazy, as the real one is
            raise AssertionError("the store must not be reached")
            yield

    class State:
        manager = Manager()
        read_batch_size = 10

    class Request:
        headers: dict = {}
        app = type("A", (), {"state": State})

    monkeypatch.setattr(module.app, "state", State, raising=False)
    with pytest.raises(HTTPException) as error:
        module.get_timeseries(Request(), uri="urn:ref:1", value_mode="x")
    assert error.value.status_code == 400
    assert "value_mode must be" in error.value.detail


def test_data_object_reads_every_stream_in_one_request():
    client = RecordingClient()
    bindings = [
        BindingInfo(nid=n, property_uri=point, stream_uri=ref, alias=alias,
                    entity_contexts=[{}], row_count=1)
        for n, (point, ref, alias) in enumerate([
            ("urn:point:pump", "urn:ref:1", "pump"),
            # Another data node on the same stream shares its rows.
            ("urn:point:port", "urn:ref:1", "port"),
            ("urn:point:tank", "urn:ref:2", "tank"),
        ])
    ]
    data = DataObject(
        _bindings=bindings, _entity_columns=[], _query_graph=QueryGraph(), _client=client,
        _query_params={"start": None, "end": None, "limit": 5, "order": "desc",
                       "cast_value": None, "value_mode": "numeric"},
    )

    df = data.dataframe(shape="narrow", compact=False)

    assert [uris for uris, _ in client.calls] == [["urn:ref:1", "urn:ref:2"]]
    assert client.calls[0][1]["limit"] == 5 and client.calls[0][1]["order"] == "desc"
    assert sorted(zip(df["data_alias"], df["stream_uri"])) == [
        ("port", "urn:ref:1"), ("pump", "urn:ref:1"), ("tank", "urn:ref:2"),
    ]

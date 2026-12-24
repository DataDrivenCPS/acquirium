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
def test_data_object_selects_transport_for_value_mode(mode, column, value):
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
            "start_ns": None,
            "end": None,
            "limit": None,
            "order": "asc",
            "cast_value": None,
            "value_mode": mode,
        },
    )

    df = data.dataframe(shape="narrow")

    assert df[column].to_list() == [value]
    assert client.calls[0][1]["value_mode"] == ("typed" if mode == "coalesce" else mode)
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


def test_typed_stream_keeps_nanoseconds_and_types_across_pages(tmp_path):
    import pyarrow as pa
    from tests.epoch_helpers import epoch_server
    from acquirium.internals.models import compute_stream_uri

    with epoch_server(tmp_path, read_batch_size=1) as (manager, _, acq):
        uri = str(compute_stream_uri("device", "mix"))
        acq.register_streams([dict(source_id="device", stream_name="mix", value_kind="numeric")])
        stream = acq.stream("device", "mix")
        schema = {"time": pl.Datetime("ns", "UTC"), "number": pl.Float64, "text": pl.String}
        assert stream.dataframe(value_mode="typed").schema == schema
        rows = pa.table({"stream": [uri] * 3, "time": pa.array([1, 2, 1000], pa.timestamp("ns", "UTC")),
                         "number": [1., None, None], "text": [None, "1.0", "fault"]})
        manager.core.wait(manager.core.engine.write("device", "mixed", rows))
        result = stream.dataframe(value_mode="typed")
        assert result.schema == schema
        assert result.with_columns(pl.col("time").cast(pl.Int64)).rows() == [
            (1, 1., None), (2, None, "1.0"), (1000, None, "fault")]
        assert stream.dataframe(value_mode="typed", end="1970-01-01T00:00:00Z").equals(result.head(2))
        exact = "1970-01-01T00:00:00.000000002Z"
        assert stream.dataframe(start=exact, end=exact, value_mode="typed").equals(result.slice(1, 1))
        assert stream.between(exact, exact).dataframe(value_mode="typed").equals(result.slice(1, 1))
        aligned = "1970-01-01T00:00:00.000000000Z"
        assert stream.dataframe(end=aligned, value_mode="typed").is_empty()
        from acquirium.Client.data_object import _apply_window
        assert _apply_window(result, exact, exact, None, "asc").equals(result.slice(1, 1))
        assert stream.dataframe(value_mode="typed", limit=1).schema == schema
        assert stream.dataframe()["value"].to_list() == [1.]

        # Compare the same descending selection across modes. Numeric text
        # must survive unchanged and filtering must precede the limit.
        for mode, expected in {
            "default": [(1, 1., None)],
            "numeric": [(1, 1., None)],
            "text": [(1000, None, "fault"), (2, None, "1.0")],
            "coalesce": [(1000, None, "fault"), (2, None, "1.0"), (1, None, "1.0")],
            "typed": [(1000, None, "fault"), (2, None, "1.0"), (1, 1., None)],
        }.items():
            options = dict(value_mode=mode, order="desc", limit=3)
            grouped = acq.client.timeseries_df_many([uri, "urn:missing"], **options)
            assert grouped.select(pl.col("ts").cast(pl.Int64), "number", "text").rows() == expected
            alone = acq.client.timeseries_df(uri, **options)
            if mode == "typed":
                assert alone.equals(grouped)
            else:
                assert alone["ts"].equals(grouped["ts"])
                assert alone["value"].to_list() == [n if t is None else t for _, n, t in expected]
        long = acq.read([stream, stream])
        assert long.columns == ["time", "stream_uri", "number", "text"]
        assert long.drop("stream_uri").equals(result)
        wide = acq.read([stream], shape="wide", order="desc")
        assert wide["mix"].to_list() == [None, None, 1.]
        assert wide["mix_text"].to_list() == ["fault", "1.0", None]
        assert acq.read([stream], shape="wide", limit=0).schema["time"] == schema["time"]
        pages = list(acq.client.timeseries_batches(uri, value_mode="typed", start_ns=1, end_ns=1000))
        assert [len(page) for page in pages] == [1, 1]


def test_grouped_read_holds_one_snapshot_until_finished_or_disconnected(tmp_path):
    import asyncio

    from requests import HTTPError
    from starlette.requests import ClientDisconnect

    from acquirium.Server.app import _arrow_response
    from acquirium.internals.models import compute_stream_uri
    from tests.epoch_helpers import epoch_server

    with epoch_server(tmp_path, read_batch_size=1) as (manager, _, acq):
        client = acq.client
        acq.register_streams([dict(source_id="meter", stream_name=name, value_kind=kind)
                              for name, kind in [("flow", "numeric"), ("state", "text")]])
        uris = [str(compute_stream_uri("meter", name)) for name in ("flow", "state")]
        first = manager.insert_timeseries_batch("meter", {"flow": [(1, 1.)], "state": [(1, "ON")]})
        pages = manager.timeseries_batches_many(uris, after=first.receipt.sequence)
        assert next(pages)["number"].to_pylist() == [1.]
        epoch = client.engine_snapshot()["epoch"]

        # Publish a correction between the numeric and text scans.
        correction = manager.insert_timeseries_batch("meter", {"state": [(1, "OFF")], "flow": [(2, 2.)]})
        after = correction.receipt.sequence
        latest = client.timeseries_df_many(uris, after=after, value_mode="typed")
        assert latest["text"].drop_nulls().to_list() == ["OFF"]
        assert [batch["text"].to_pylist() for batch in pages] == [["ON"]]
        # A receipt is a lower bound. Only an explicit epoch pins the old value.
        original = first.receipt.sequence
        assert client.timeseries_df(uris[1], after=original)["value"].to_list() == ["OFF"]
        assert client.timeseries_df(uris[1], after=original, epoch=epoch)["value"].to_list() == ["ON"]
        for pinned, values in [(None, [1., 2.]), (epoch, [1.])]:
            grouped = client.timeseries_df_many(uris, after=original, epoch=pinned, value_mode="typed")
            counts = client.timeseries_info_batch(uris, after=original, epoch=pinned)
            assert grouped["number"].drop_nulls().to_list() == values
            assert counts[uris[0]].row_count == len(values)
        with pytest.raises(HTTPError, match="epoch precedes"):
            client.timeseries_df_many(uris, epoch=epoch, after=after)

        # Interrupt an actual ASGI response mid-stream. A leaked snapshot
        # would prevent the engine from pruning this epoch.
        # Pruning stops at the evaluated source epoch. The evaluator may
        # have published its result in a later epoch that is still protected.
        current, = manager.core.epochs_of([after])
        assert current > epoch
        engine = manager.core.engine
        batches = manager.timeseries_batches_many(uris, value_mode="typed", epoch=epoch, batch_size=1)
        assert engine.prune(current) == epoch

        async def disconnect(message):
            if message["type"] == "http.response.body":
                raise OSError("connection lost")

        with pytest.raises(ClientDisconnect):
            scope = {"type": "http", "asgi": {"spec_version": "2.4"}}
            asyncio.run(_arrow_response(batches)(scope, None, disconnect))
        assert engine.prune(current) == current
        with pytest.raises(HTTPError, match="retention"):
            client.timeseries_df_many(uris, epoch=epoch, value_mode="typed")
        with pytest.raises(HTTPError, match="retention"):
            client.timeseries_df(uris[0], epoch=epoch, value_mode="typed")


def test_point_units_are_applied_before_string_presentation(ac):
    from acquirium.internals.models import compute_stream_uri

    source = "power-presentation"
    watts = "http://qudt.org/vocab/unit/W"
    kilowatts = "http://qudt.org/vocab/unit/KiloW"
    ac.register_streams([dict(source_id=source, stream_name=kind, value_kind=kind, unit=watts)
                         for kind in ("numeric", "text")])
    ac.client.insert_timeseries_batch(source, {"numeric": [(1, 2000.), (2, "fault")], "text": [(1, "003000")]})

    def read(mode="default", cast=None, kind="numeric"):
        """Read a meter in watts through a binding annotated in kilowatts."""
        binding = BindingInfo(nid=1, property_uri="urn:power", stream_uri=str(compute_stream_uri(source, kind)),
                              alias="power", entity_contexts=[{}], stream_unit=watts, property_unit=kilowatts)
        data = DataObject(_bindings=[binding], _entity_columns=[], _query_graph=QueryGraph(),
                          _client=ac.client, _query_params={"value_mode": mode, "cast_value": cast})
        frame = data.dataframe(shape="narrow", compact=False)
        assert data.units() == {"power": [kilowatts]}
        return frame.select("value_numeric", "value_text").rows()

    assert read() == [(2., None)]
    assert read("typed", "float") == [(2., None), (None, "fault")]
    assert read(cast="str") == [(None, "2.0")]
    assert read("coalesce") == [(None, "2.0"), (None, "fault")]
    assert read("typed", "str") == [(None, "2.0"), (None, "fault")]
    # Numeric-looking text only participates in conversion with a numeric cast.
    assert read("coalesce", kind="text") == [(None, "003000")]
    assert read("coalesce", "float", kind="text") == [(3., None)]


@pytest.mark.parametrize("materialize_first", [False, True], ids=["lazy", "eager"])
@pytest.mark.parametrize("annotated", ["W", "KiloW"], ids=["stored-unit", "automatic-conversion"])
def test_coalesced_conversion_preserves_numbers_until_display(ac, materialize_first, annotated):
    from acquirium.internals.models import compute_stream_uri

    unit = "http://qudt.org/vocab/unit/"
    source = f"coalesced-{annotated}-{materialize_first}"
    ac.register_streams([dict(source_id=source, stream_name=kind, value_kind=kind, unit=unit + "W")
                         for kind in ("numeric", "text")])
    ac.client.insert_timeseries_batch(source, {"numeric": [(1, "fault"), (2, 2000.)], "text": [(1, "003000")]})
    bindings = [
        BindingInfo(nid=i, property_uri=f"urn:{kind}", stream_uri=str(compute_stream_uri(source, kind)),
                    alias=kind, entity_contexts=[{}], stream_unit=unit + "W", property_unit=unit + annotated)
        for i, kind in enumerate(("numeric", "text"))
    ]
    data = DataObject(_bindings=bindings, _entity_columns=[], _query_graph=QueryGraph(),
                      _client=ac.client, _query_params={"value_mode": "coalesce"})
    original = "2000.0" if annotated == "W" else "2.0"
    if materialize_first:
        assert data["numeric"]["value"].to_list() == ["fault", original]

    converted = data.convert_to(unit + "MegaW")
    assert converted.units()["numeric"] == [unit + "MegaW"]
    frame = converted.dataframe(shape="narrow", compact=False)
    assert frame["value_numeric"].null_count() == 3
    assert frame.filter(pl.col("data_alias") == "numeric")["value_text"].to_list() == ["fault", "0.002"]
    assert converted["text"]["value"].to_list() == ["003000"]
    assert converted.latest("numeric")["value"].to_list() == ["0.002"]
    assert data["numeric"]["value"].to_list() == ["fault", original]

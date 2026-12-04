from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
from rdflib import Graph, Literal, URIRef
from rdflib.namespace import RDF, RDFS

from acquirium.Client.acquirium import Acquirium
from acquirium.Client.client import AcquiriumClient
from acquirium.registration import Registrar
from acquirium.internals.models import compute_stream_uri
from acquirium.Storage.graph_registry import METADATA_SOURCE_ID
from acquirium.internals.internals_namespaces import (
    ACQUIRIUM_DB_URI,
    ACQUIRIUM_REF_NAME,
    ACQUIRIUM_SOURCE_ID,
    ACQUIRIUM_VALUE_KIND,
    DATA_SOURCE,
    HAS_EXTERNAL_REFERENCE,
    HAS_MEDIUM,
    HAS_UNIT,
    IS_DISCONNECTED,
    STORED_AT,
    VIRTUAL_POINT,
)

_TEST_PROP = URIRef("urn:test:prop:fileLocation")


def _registrar() -> Registrar:
    """A planner with an empty graph whose writes are mocks to inspect."""
    registrar = Registrar(MagicMock())
    registrar.insert_graph = MagicMock()
    registrar._property_metadata = MagicMock(return_value={})
    registrar._units_compatible = MagicMock(return_value=False)
    registrar._stream_properties = MagicMock(return_value={})
    registrar._node_labels = MagicMock(return_value={})
    registrar.sparql_update = MagicMock()
    return registrar


def _point(stream_name: str, source_id: str = "demo-source") -> str:
    return f"{compute_stream_uri(source_id, stream_name)}__point"


def test_register_streams_inserts_one_graph_for_multiple_streams():
    registrar = _registrar()

    registrar.register_streams(
        [
            {
                "property_uri": "urn:test:point:temp",
                "source_id": "demo-source",
                "stream_name": "temp",
                "value_kind": "numeric",
                "data_source": "CSV",
                "properties": {_TEST_PROP: Literal("demo.csv")},
            },
            {
                "property_uri": "urn:test:point:rh",
                "source_id": "demo-source",
                "stream_name": "rh",
                "value_kind": "numeric",
                "data_source": "CSV",
                "properties": {_TEST_PROP: Literal("demo.csv")},
            },
        ]
    )

    registrar.insert_graph.assert_called_once()
    graph_text = registrar.insert_graph.call_args[0][0]
    g = Graph().parse(data=graph_text, format="turtle")

    for stream_name in ("temp", "rh"):
        property_uri = URIRef(f"urn:test:point:{stream_name}")
        stream_uri = compute_stream_uri("demo-source", stream_name)
        assert (property_uri, RDF.type, VIRTUAL_POINT) in g
        assert (property_uri, HAS_EXTERNAL_REFERENCE, stream_uri) in g
        assert (property_uri, DATA_SOURCE, Literal("CSV")) in g
        assert (stream_uri, ACQUIRIUM_SOURCE_ID, Literal("demo-source")) in g
        assert (stream_uri, ACQUIRIUM_REF_NAME, Literal(stream_name)) in g
        assert (stream_uri, ACQUIRIUM_VALUE_KIND, Literal("numeric")) in g
        assert (stream_uri, STORED_AT, ACQUIRIUM_DB_URI) in g
        assert (stream_uri, _TEST_PROP, Literal("demo.csv")) in g


def test_register_stream_without_point_uri_mints_dummy_point():
    registrar = _registrar()

    registrar.register_streams([{"source_id": "demo-source", "stream_name": "cpu_percent", "value_kind": "numeric"}])

    registrar.insert_graph.assert_called_once()
    graph_text = registrar.insert_graph.call_args[0][0]
    g = Graph().parse(data=graph_text, format="turtle")
    stream_uri = compute_stream_uri("demo-source", "cpu_percent")

    assert (stream_uri, ACQUIRIUM_SOURCE_ID, Literal("demo-source")) in g
    assert (stream_uri, ACQUIRIUM_REF_NAME, Literal("cpu_percent")) in g
    assert (stream_uri, ACQUIRIUM_VALUE_KIND, Literal("numeric")) in g
    assert (stream_uri, STORED_AT, ACQUIRIUM_DB_URI) in g
    points = list(g.subjects(HAS_EXTERNAL_REFERENCE, stream_uri))
    assert len(points) == 1
    assert (points[0], RDF.type, VIRTUAL_POINT) in g
    assert (points[0], RDFS.label, Literal("cpu_percent")) in g
    assert (points[0], IS_DISCONNECTED, Literal(True)) in g


def test_register_streams_without_point_uri_mint_one_dummy_point_each():
    registrar = _registrar()

    registrar.register_streams([
        {"source_id": "demo-source", "stream_name": "temp", "value_kind": "numeric"},
        {"source_id": "demo-source", "stream_name": "rh", "value_kind": "numeric"},
    ])

    registrar.insert_graph.assert_called_once()
    graph_text = registrar.insert_graph.call_args[0][0]
    g = Graph().parse(data=graph_text, format="turtle")

    for stream_name in ("temp", "rh"):
        stream_uri = compute_stream_uri("demo-source", stream_name)
        assert (stream_uri, ACQUIRIUM_SOURCE_ID, Literal("demo-source")) in g
        assert (stream_uri, ACQUIRIUM_REF_NAME, Literal(stream_name)) in g
        assert (stream_uri, ACQUIRIUM_VALUE_KIND, Literal("numeric")) in g
        assert (stream_uri, STORED_AT, ACQUIRIUM_DB_URI) in g
        assert len(list(g.subjects(HAS_EXTERNAL_REFERENCE, stream_uri))) == 1

    assert len(list(g.subjects(RDF.type, VIRTUAL_POINT))) == 2


def _registered_labels(registrar: Registrar) -> list[str]:
    g = Graph().parse(data=registrar.insert_graph.call_args[0][0], format="turtle")
    return sorted(str(label) for subject, label in g.subject_objects(RDFS.label) if subject != ACQUIRIUM_DB_URI)


def test_register_again_with_a_label_replaces_the_old_label():
    registrar = _registrar()
    registrar._node_labels = MagicMock(return_value={_point("temp"): ["temp"]})

    registrar.register_streams([{"source_id": "demo-source", "stream_name": "temp", "label": "Temperature"}])

    point = f"{compute_stream_uri('demo-source', 'temp')}__point"
    own, metadata = registrar.sparql_update.call_args_list
    assert own[0][0] == f"DELETE WHERE {{ <{point}> <{RDFS.label}> ?label }}"
    assert own[1] == {"source_id": "demo-source"}
    # the label insert_metadata may have written on the generated property goes too
    assert f"?p = <{RDFS.label}>" in metadata[0][0] and f"<{point}>" in metadata[0][0]
    assert metadata[1] == {"source_id": "metadata"}
    assert _registered_labels(registrar) == ["Temperature"]


def test_register_again_without_a_label_keeps_the_given_label():
    registrar = _registrar()
    registrar._node_labels = MagicMock(return_value={_point("temp"): ["Temperature"]})

    registrar.register_streams([{"source_id": "demo-source", "stream_name": "temp"}])

    registrar.sparql_update.assert_not_called()
    assert _registered_labels(registrar) == ["Temperature"]


def test_register_again_with_the_same_label_deletes_nothing():
    registrar = _registrar()
    registrar._node_labels = MagicMock(return_value={_point("temp"): ["Temperature"]})

    registrar.register_streams([{"source_id": "demo-source", "stream_name": "temp", "label": "Temperature"}])

    registrar.sparql_update.assert_not_called()
    assert _registered_labels(registrar) == ["Temperature"]


def test_register_stream_without_point_uri_and_stream_name_raises():
    registrar = _registrar()

    with pytest.raises(ValueError, match="property_uri or a"):
        registrar.register_streams([{"source_id": "demo-source"}])
    registrar.insert_graph.assert_not_called()


_MG_L = "http://qudt.org/vocab/unit/MilliGM-PER-L"
_G_L = "http://qudt.org/vocab/unit/GM-PER-L"
_DEG_C = "http://qudt.org/vocab/unit/DEG_C"
_WATER = "https://watermetadata.org/ontology/watr#Water"
_MASS_CONC = "http://qudt.org/vocab/quantitykind/MassConcentration"
_DENSITY = "http://qudt.org/vocab/quantitykind/Density"


def test_register_streams_conflicting_metadata_fails_before_insert():
    registrar = _registrar()
    registrar._property_metadata = MagicMock(return_value={"quantity_kind": _MASS_CONC})

    with pytest.raises(ValueError, match="quantity_kind mismatch"):
        registrar.register_streams([{
            "property_uri": "urn:test:point:conc",
            "source_id": "demo-source",
            "stream_name": "conc",
            "quantity_kind": _DENSITY,
        }])
    registrar.insert_graph.assert_not_called()


def test_register_streams_unconvertible_unit_fails():
    registrar = _registrar()
    registrar._property_metadata = MagicMock(return_value={"unit": _DEG_C})

    with pytest.raises(ValueError, match="not convertible"):
        registrar.register_streams([{
            "property_uri": "urn:test:point:conc",
            "source_id": "demo-source",
            "stream_name": "conc",
            "unit": _MG_L,
        }])
    registrar._units_compatible.assert_called_once_with(URIRef(_MG_L), _DEG_C)
    registrar.insert_graph.assert_not_called()


def test_register_streams_convertible_unit_becomes_storage_unit():
    registrar = _registrar()
    registrar._property_metadata = MagicMock(return_value={"unit": _G_L})
    registrar._units_compatible = MagicMock(return_value=True)

    registrar.register_streams([{
        "property_uri": "urn:test:point:conc",
        "source_id": "demo-source",
        "stream_name": "conc",
        "unit": _MG_L,
    }])

    g = Graph().parse(data=registrar.insert_graph.call_args[0][0], format="turtle")
    stream_uri = compute_stream_uri("demo-source", "conc")
    point = URIRef("urn:test:point:conc")
    assert (stream_uri, HAS_UNIT, URIRef(_MG_L)) in g
    # the point keeps its own unit; reads convert ref -> point automatically
    assert list(g.objects(point, HAS_UNIT)) == []


def test_register_streams_matching_unit_lands_on_reference():
    registrar = _registrar()
    registrar._property_metadata = MagicMock(return_value={"unit": _MG_L})

    registrar.register_streams([{
        "property_uri": "urn:test:point:conc",
        "source_id": "demo-source",
        "stream_name": "conc",
        "unit": _MG_L,
        "medium": _WATER,  # the point lacks it -> added to the point
    }])

    g = Graph().parse(data=registrar.insert_graph.call_args[0][0], format="turtle")
    stream_uri = compute_stream_uri("demo-source", "conc")
    point = URIRef("urn:test:point:conc")
    assert (stream_uri, HAS_UNIT, URIRef(_MG_L)) in g
    assert (point, HAS_UNIT, URIRef(_MG_L)) not in g
    assert (point, HAS_MEDIUM, URIRef(_WATER)) in g


def test_insert_timeseries_batch_chunks_at_acquirium_facade():
    aq = Acquirium.__new__(Acquirium)
    aq.client = MagicMock()
    aq.insert_batch_rows = 3
    aq.client.insert_timeseries_batch.side_effect = lambda source_id, streams: {
        "ok": True,
        "rows_inserted": sum(len(rows) for rows in streams.values()),
    }

    ts = datetime(2026, 4, 28, tzinfo=timezone.utc)
    result = aq.insert_timeseries_batch(
        "source-a",
        {
            "temp": [(ts, 1.0), (ts, 2.0)],
            "rh": [(ts, 3.0), (ts, 4.0)],
        },
    )

    assert result == {"ok": True, "rows_inserted": 4, "batches": 2}
    assert aq.client.insert_timeseries_batch.call_count == 2
    first_source, first_chunk = aq.client.insert_timeseries_batch.call_args_list[0].args
    second_source, second_chunk = aq.client.insert_timeseries_batch.call_args_list[1].args
    assert first_source == second_source == "source-a"
    assert sum(len(rows) for rows in first_chunk.values()) == 3
    assert sum(len(rows) for rows in second_chunk.values()) == 1
    assert set(first_chunk) == {"temp", "rh"}
    assert set(second_chunk) == {"rh"}


_BAR = "http://qudt.org/vocab/unit/BAR"
_PA = "http://qudt.org/vocab/unit/PA"
_PLANT = "urn:test:plant:pressure"


def _connecting_registrar(generated: dict, plant: dict, documents: dict | None = None) -> Registrar:
    """A registrar whose graph holds the stream ``pt`` on its generated property."""
    registrar = _registrar()
    stream_uri = str(compute_stream_uri("demo-source", "pt"))
    registrar._stream_properties = MagicMock(return_value={stream_uri: [_point("pt")]})
    registrar._node_labels = MagicMock(return_value={_point("pt"): ["pt"]})
    registrar._property_metadata = MagicMock(
        side_effect=lambda uri: generated if uri == _point("pt") else plant)
    registrar._units_compatible = MagicMock(return_value=True)
    registrar.metadata_documents = MagicMock(
        return_value=documents or {_point("pt"): {}, _PLANT: {}})
    registrar._plan_metadata = MagicMock(return_value=[])
    registrar._write_metadata = MagicMock()
    return registrar


def _connect(registrar: Registrar, **fields) -> None:
    registrar.register_streams([{
        "source_id": "demo-source", "stream_name": "pt", "property_uri": _PLANT, **fields}])


def test_register_stream_without_property_is_not_marked_once_given_one():
    registrar = _registrar()

    registrar.register_streams([{
        "source_id": "demo-source", "stream_name": "pt", "property_uri": _PLANT}])

    g = Graph().parse(data=registrar.insert_graph.call_args[0][0], format="turtle")
    assert list(g.triples((None, IS_DISCONNECTED, None))) == []


def test_connecting_a_stream_replaces_its_generated_property():
    registrar = _connecting_registrar({"unit": _BAR}, {"unit": _PA})

    _connect(registrar)

    g = Graph().parse(data=registrar.insert_graph.call_args[0][0], format="turtle")
    stream_uri = compute_stream_uri("demo-source", "pt")
    assert (URIRef(_PLANT), HAS_EXTERNAL_REFERENCE, stream_uri) in g
    assert list(g.triples((URIRef(_point("pt")), None, None))) == []
    # a convertible unit stays with the stream, as the unit its rows are stored in
    assert (stream_uri, HAS_UNIT, URIRef(_BAR)) in g
    assert list(g.objects(URIRef(_PLANT), HAS_UNIT)) == []
    removal = f"DELETE WHERE {{ <{_point('pt')}> ?p ?o }}"
    assert [(call.args[0], call.kwargs) for call in registrar.sparql_update.call_args_list] == [
        (removal, {"source_id": "demo-source"}),
        (removal, {"source_id": METADATA_SOURCE_ID}),
    ]


def test_connecting_a_stream_moves_what_the_property_lacks():
    registrar = _connecting_registrar(
        {"unit": _MG_L, "medium": _WATER, "data_source": "Lab"}, {},
        {_point("pt"): {"sampled_by": "night shift", "info": {"year": 2019}}, _PLANT: {}})

    _connect(registrar)

    g = Graph().parse(data=registrar.insert_graph.call_args[0][0], format="turtle")
    plant = URIRef(_PLANT)
    assert (plant, HAS_UNIT, URIRef(_MG_L)) in g
    assert (plant, HAS_MEDIUM, URIRef(_WATER)) in g
    assert (plant, DATA_SOURCE, Literal("Lab")) in g
    assert registrar._plan_metadata.call_args[0][0] == {
        _PLANT: {"sampled_by": "night shift", "info": {"year": 2019}}}


def test_connecting_a_stream_with_an_unconvertible_unit_fails():
    registrar = _connecting_registrar({"unit": _DEG_C}, {"unit": _PA})
    registrar._units_compatible = MagicMock(return_value=False)

    with pytest.raises(ValueError, match="not convertible.*pass the key in this call"):
        _connect(registrar)
    registrar.insert_graph.assert_not_called()
    registrar.sparql_update.assert_not_called()


def test_connecting_a_stream_with_a_conflicting_field_fails():
    registrar = _connecting_registrar({"quantity_kind": _DENSITY}, {"quantity_kind": _MASS_CONC})

    with pytest.raises(ValueError, match="quantity_kind mismatch"):
        _connect(registrar)
    registrar.insert_graph.assert_not_called()
    registrar.sparql_update.assert_not_called()


def test_connecting_a_stream_keeps_the_property_value_of_a_conflicting_key():
    registrar = _connecting_registrar({}, {}, {
        _point("pt"): {"sampled_by": "night shift", "site": "north"},
        _PLANT: {"sampled_by": "day shift"}})

    _connect(registrar)

    assert len(registrar.warnings) == 1
    assert "'sampled_by' of stream 'demo-source'/'pt' is not moved" in registrar.warnings[0]

    assert registrar._plan_metadata.call_args[0][0] == {_PLANT: {"site": "north"}}
    registrar.insert_graph.assert_called_once()


def test_connecting_a_stream_keeps_the_property_substance_and_data_source():
    chlorine, ammonia = "urn:test:substance:chlorine", "urn:test:substance:ammonia"
    registrar = _connecting_registrar(
        {"substance": chlorine, "data_source": "Lab"},
        {"substance": ammonia, "data_source": "SCADA"})

    _connect(registrar)

    assert sorted(w.split(" of stream")[0] for w in registrar.warnings) == ["'data_source'", "'substance'"]
    g = Graph().parse(data=registrar.insert_graph.call_args[0][0], format="turtle")
    assert list(g.objects(URIRef(_PLANT), DATA_SOURCE)) == []
    assert not any(str(o) == chlorine for o in g.objects(URIRef(_PLANT), None))


def test_connecting_a_stream_with_a_conflicting_medium_fails():
    registrar = _connecting_registrar({"medium": _WATER}, {"medium": "urn:test:medium:air"})

    with pytest.raises(ValueError, match="medium mismatch"):
        _connect(registrar)
    registrar.insert_graph.assert_not_called()
    registrar.sparql_update.assert_not_called()


def test_a_value_given_while_connecting_settles_a_conflict():
    registrar = _connecting_registrar(
        {"quantity_kind": _DENSITY}, {"quantity_kind": _MASS_CONC},
        {_point("pt"): {"sampled_by": "night shift"}, _PLANT: {"sampled_by": "day shift"}})

    _connect(registrar, quantity_kind=URIRef(_MASS_CONC), metadata={"sampled_by": "both shifts"})

    registrar.insert_graph.assert_called_once()
    assert registrar._plan_metadata.call_args[0][0] == {_PLANT: {"sampled_by": "both shifts"}}


def test_a_given_label_moves_when_the_property_has_none():
    registrar = _connecting_registrar({}, {})
    registrar._node_labels = MagicMock(return_value={_point("pt"): ["Feed pressure"]})

    _connect(registrar)

    assert _registered_labels(registrar) == ["Feed pressure"]


def test_the_stream_name_label_does_not_move():
    registrar = _connecting_registrar({}, {})

    _connect(registrar)

    assert _registered_labels(registrar) == []


def test_registering_a_connected_stream_again_describes_its_property():
    registrar = _registrar()
    stream_uri = str(compute_stream_uri("demo-source", "pt"))
    registrar._stream_properties = MagicMock(return_value={stream_uri: [_PLANT]})

    registrar.register_streams([{"source_id": "demo-source", "stream_name": "pt", "medium": _WATER}])

    g = Graph().parse(data=registrar.insert_graph.call_args[0][0], format="turtle")
    assert (URIRef(_PLANT), HAS_MEDIUM, URIRef(_WATER)) in g
    assert list(g.triples((URIRef(_point("pt")), None, None))) == []
    registrar.sparql_update.assert_not_called()


def test_registering_a_stream_on_several_properties_again_needs_a_property_uri():
    registrar = _registrar()
    stream_uri = str(compute_stream_uri("demo-source", "pt"))
    registrar._stream_properties = MagicMock(return_value={stream_uri: [_PLANT, "urn:test:plant:other"]})

    with pytest.raises(ValueError, match="connected to several properties"):
        registrar.register_streams([{"source_id": "demo-source", "stream_name": "pt"}])
    registrar.insert_graph.assert_not_called()


def test_a_property_uri_given_as_a_curie_is_expanded():
    registrar = _registrar()
    registrar._expand_curie = MagicMock(return_value="urn:test:plant:pressure")

    registrar.register_streams([{
        "source_id": "demo-source", "stream_name": "pt", "property_uri": "plant:pressure"}])

    registrar._expand_curie.assert_called_once_with("plant:pressure")
    g = Graph().parse(data=registrar.insert_graph.call_args[0][0], format="turtle")
    assert (URIRef(_PLANT), HAS_EXTERNAL_REFERENCE, compute_stream_uri("demo-source", "pt")) in g


def test_register_again_replaces_the_unit_of_a_generated_property():
    """A stream registered on its own holds one unit: the new one replaces
    the old one in its own graph and in the metadata graph."""
    registrar = _registrar()
    point = _point("temp")
    stream_uri = str(compute_stream_uri("demo-source", "temp"))
    registrar._stream_properties = MagicMock(return_value={stream_uri: [point]})
    registrar._node_labels = MagicMock(return_value={point: ["temp"]})
    registrar._builtin_values = MagicMock(return_value={"unit": {_MG_L}})

    registrar.register_streams([{"source_id": "demo-source", "stream_name": "temp", "unit": _DEG_C}])

    own, metadata = registrar.sparql_update.call_args_list
    assert own[1] == {"source_id": "demo-source"} and metadata[1] == {"source_id": "metadata"}
    for update in (own[0][0], metadata[0][0]):
        assert f"DELETE {{ <{point}> ?p ?o }}" in update
        assert "?p = <http://qudt.org/schema/qudt/hasUnit>" in update
    registrar._units_compatible.assert_not_called()


def test_register_again_with_the_same_unit_removes_nothing():
    registrar = _registrar()
    point = _point("temp")
    stream_uri = str(compute_stream_uri("demo-source", "temp"))
    registrar._stream_properties = MagicMock(return_value={stream_uri: [point]})
    registrar._node_labels = MagicMock(return_value={point: ["temp"]})
    registrar._builtin_values = MagicMock(return_value={"unit": {_MG_L}})

    registrar.register_streams([{"source_id": "demo-source", "stream_name": "temp", "unit": _MG_L}])

    registrar.sparql_update.assert_not_called()


def test_metadata_on_a_stream_is_written_on_its_property():
    from acquirium.Client.streams import Stream

    client = AcquiriumClient()
    stream_uri = str(compute_stream_uri("demo-source", "temp"))
    client._stream_properties = MagicMock(return_value={stream_uri: [_point("temp")]})
    client.insert_metadata = MagicMock(return_value={"ok": True})

    Stream(stream_uri, client).insert_metadata({"sampled_by": "day shift"})
    client.insert_metadata.assert_called_once_with({_point("temp"): {"sampled_by": "day shift"}})

    client._stream_properties = MagicMock(return_value={})
    with pytest.raises(ValueError, match="is not registered"):
        client.stream_property(stream_uri)
    client._stream_properties = MagicMock(return_value={stream_uri: ["urn:a", "urn:b"]})
    with pytest.raises(ValueError, match="several properties"):
        client.stream_property(stream_uri)


def test_registration_codec_round_trips_terms_and_dates():
    import json
    from datetime import date

    from rdflib.namespace import XSD

    from acquirium.registration import decode_streams, encode_streams

    stream = {
        "source_id": "lab", "stream_name": "t1", "unit": URIRef("http://qudt.org/vocab/unit/DEG_C"),
        "properties": {
            URIRef("urn:ex:gain"): Literal("1.5", datatype=XSD.decimal),
            URIRef("urn:ex:note"): Literal("http://looks.like/a/uri"),
            URIRef("urn:ex:name"): Literal("Pumpe", lang="de"),
            URIRef("urn:ex:link"): URIRef("urn:ex:other"),
        },
        "metadata": {"installed": date(2026, 1, 2), "checked": datetime(2026, 1, 2, 3, tzinfo=timezone.utc),
                     "site": {"tags": ["a", "b"], "count": 3}},
    }
    (decoded,) = decode_streams(json.loads(json.dumps(encode_streams([stream]))))
    assert decoded == stream
    assert all(type(key) is URIRef for key in decoded["properties"])


def test_registration_accepts_plain_json_from_other_languages():
    from acquirium.registration import decode_streams

    (decoded,) = decode_streams([{
        "source_id": "lab", "stream_name": "t1", "unit": "http://qudt.org/vocab/unit/DEG_C",
        "properties": {"urn:ex:gain": 1.5},
        "metadata": {"installed": {"@value": "2026-01-02", "@type": "http://www.w3.org/2001/XMLSchema#date"}},
    }])
    assert decoded["unit"] == "http://qudt.org/vocab/unit/DEG_C"
    assert decoded["properties"] == {URIRef("urn:ex:gain"): 1.5}
    assert decoded["metadata"]["installed"].isoformat() == "2026-01-02"
    with pytest.raises(ValueError, match="unknown value object"):
        decode_streams([{"metadata": {"x": {"@value": "1", "@kind": "odd"}}}])

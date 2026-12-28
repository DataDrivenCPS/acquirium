"""Tests for acquirium.Client.explore.core — the Query builder.

Graph-shape assertions plus SPARQL parity against equivalent legacy Q
chains. All inputs are URIs, which bypass text resolution in both builders,
so no server/client is needed.
"""

import re

import pytest

from rdflib import URIRef
from rdflib.plugins.sparql import prepareQuery

from acquirium.Client.explore.core import Query, Unresolved
from acquirium.Client.streams import Stream
from acquirium.internals.models import compute_stream_uri

CLS_A = "urn:test#TypeA"
CLS_B = "urn:test#TypeB"
INST = "urn:test:instance#x1"
PRED_P = "urn:test#p"


def q() -> Query:
    return Query()


@pytest.fixture(autouse=True)
def no_hidden_defaults():
    """Parity vs the legacy compiler needs the hidden-predicate filters off."""
    from acquirium.Client.explore.hidden import hidden_predicates, hidden_prefixes, unhide
    unhide(*hidden_predicates(), *hidden_prefixes())
    yield
    unhide()


class TestEntity:
    def test_adds_node_with_class(self):
        b = q().entity(CLS_A, alias="a")
        g = b.query_graph
        assert g.nodes[0].constraints == {"rdf_class": CLS_A}
        assert g.current_pointer == 0
        assert g.aliases["a"] == 0

    def test_uri_only(self):
        b = q().entity(uri=INST, alias="x")
        assert b.query_graph.nodes[0].constraints == {"instance_uri": INST}

    def test_requires_cls_or_uri(self):
        with pytest.raises(ValueError):
            q().entity()

    def test_immutability(self):
        b1 = q().entity(CLS_A, alias="a")
        b2 = b1.entity(CLS_B, alias="b")
        assert len(b1.query_graph.nodes) == 1
        assert len(b2.query_graph.nodes) == 2
        assert b2.query_graph.current_pointer == 1

    def test_fresh_cache_per_step(self):
        b1 = q().entity(CLS_A)
        b1.cache["execute"] = {"columns": [], "rows": []}
        b2 = b1.entity(CLS_B)
        assert b2.cache == {}


class TestRelated:
    def test_any_defaults_to_bounded_wildcard_program(self):
        b = q().entity(CLS_A, alias="a").related(CLS_B, alias="b")
        (edge,) = b.query_graph.edges
        assert edge.patterns == ((((("*", None),),), True),)
        assert edge.hops == 3 and edge.predicates is None and edge.direction is None

    def test_any_unbounded_is_explicit(self):
        b = q().entity(CLS_A, alias="a").related(CLS_B, alias="b", max_depth=0)
        assert b.query_graph.edges[0].hops == 0

    def test_predicates_default_one_hop(self):
        b = q().entity(CLS_A, alias="a").related(CLS_B, alias="b", via=[PRED_P])
        (edge,) = b.query_graph.edges
        assert edge.hops == 1 and edge.predicates == [PRED_P]

    def test_max_depth_override(self):
        b = q().entity(CLS_A).related(CLS_B, via=[PRED_P], max_depth=2)
        assert b.query_graph.edges[0].hops == 2

    def test_inverse_predicate_passthrough(self):
        b = q().entity(CLS_A).related(CLS_B, via=[f"^{PRED_P}"])
        assert b.query_graph.edges[0].predicates == [f"^{PRED_P}"]

    def test_direction_edge(self):
        b = q().entity(CLS_A, alias="a").related(CLS_B, alias="b", direction="upstream")
        (edge,) = b.query_graph.edges
        assert edge.direction == "upstream" and edge.hops == 3

    def test_frm_alias(self):
        b = (q().entity(CLS_A, alias="a").entity(CLS_B, alias="b")
             .related(CLS_A, alias="c", frm="a"))
        (edge,) = b.query_graph.edges
        assert edge.source_id == 0 and edge.target_id == 2

    def test_errors(self):
        with pytest.raises(ValueError):
            q().related(CLS_A)  # no source
        base = q().entity(CLS_A)
        with pytest.raises(ValueError):
            base.related(CLS_B, direction="sideways")
        with pytest.raises(ValueError):
            base.related(CLS_B, via=[PRED_P], direction="upstream")
        with pytest.raises(ValueError):
            base.related(CLS_B, via=42)  # not a valid via expression


class TestMeasurement:
    def test_attaches_data_node(self):
        b = q().entity(CLS_A, alias="ro").measurement()
        g = b.query_graph
        assert g.nodes[1].constraints == {"is_data_node": True}
        assert 1 in g.data_nodes
        assert g.aliases["ro_data"] == 1
        (edge,) = g.edges
        assert edge.source_id == 0 and edge.target_id == 1 and edge.hops == 1

    def test_alias_and_frm(self):
        b = (q().entity(CLS_A, alias="a").entity(CLS_B, alias="b")
             .measurement(frm="a", alias="m"))
        g = b.query_graph
        assert g.aliases["m"] == 2
        assert g.edges[0].source_id == 0

    def test_star_expands_all_entities(self):
        b = q().entity(CLS_A, alias="a").entity(CLS_B, alias="b").measurement(frm="*")
        g = b.query_graph
        assert sorted(g.data_nodes) == [2, 3]
        assert g.aliases["a_data"] == 2 and g.aliases["b_data"] == 3

    def test_direction_builds_mid_node_with_own_connection_point(self):
        b = q().entity(CLS_A, alias="ro").measurement(direction="upstream", max_depth=2)
        g = b.query_graph
        assert g.aliases["ro_upstream_entity"] == 1
        assert g.aliases["ro_upstream_data"] == 2
        mid_edge, data_edge = g.edges
        assert mid_edge.direction == "upstream" and mid_edge.hops == 2
        assert mid_edge.own_cp_class == "http://data.ashrae.org/standard223#InletConnectionPoint"
        assert data_edge.hops == 1 and data_edge.cp_filter is None and data_edge.cp_union
        assert 2 in g.data_nodes

    def test_root_form_on_empty_query(self):
        b = q().measurement()
        g = b.query_graph
        assert g.nodes[0].constraints == {"is_data_node": True}
        assert 0 in g.data_nodes and not g.edges
        assert g.aliases["data"] == 0

    def test_root_form_with_attrs_and_alias(self):
        qk = "http://qudt.org/vocab/quantitykind/PH"
        b = q().measurement(alias="ph", quantity_kind=qk)
        g = b.query_graph
        assert g.aliases["ph"] == 0
        assert g.data_nodes[0].filters == {"quantity_kind": qk}

    def test_unknown_frm_still_errors(self):
        with pytest.raises(ValueError):
            q().entity(CLS_A).measurement(frm="nope")


class TestAliasUniqueness:
    """Explicit aliases raise on collision; derived aliases auto-uniquify."""

    def test_default_aliases_uniquified(self):
        b = q().entity(CLS_A).entity(CLS_A)
        assert set(b.query_graph.aliases) == {"TypeA", "TypeA_2"}

    def test_entity_explicit_duplicate_raises(self):
        with pytest.raises(ValueError, match="entity: alias 'x' is already used"):
            q().entity(CLS_A, alias="x").entity(CLS_B, alias="x")

    def test_related_explicit_duplicate_raises(self):
        with pytest.raises(ValueError, match="related: alias 'x' is already used"):
            q().entity(CLS_A, alias="x").related(CLS_B, alias="x")

    def test_alias_steal_raises(self):
        b = q().entity(CLS_A, alias="a").entity(CLS_B, alias="b")
        with pytest.raises(ValueError, match="alias: alias 'a' is already used"):
            b.alias("a")

    def test_alias_rename_to_own_name_ok(self):
        b = q().entity(CLS_A, alias="a").alias("a")
        assert b.query_graph.aliases["a"] == 0

    def test_measurement_derived_alias_uniquified(self):
        b = q().entity(CLS_A, alias="ro").measurement().refocus("ro").measurement()
        g = b.query_graph
        assert g.aliases["ro_data"] == 1 and g.aliases["ro_data_2"] == 2
        assert g.aliases_reverse[1] == "ro_data" and g.aliases_reverse[2] == "ro_data_2"

    def test_measurement_explicit_duplicate_raises(self):
        b = q().entity(CLS_A, alias="ro").measurement(alias="m")
        with pytest.raises(ValueError, match="measurement: alias 'm' is already used"):
            b.refocus("ro").measurement(alias="m")

    def test_directional_measurement_twice_uniquified(self):
        b = (q().entity(CLS_A, alias="ro")
             .measurement(direction="upstream").refocus("ro")
             .measurement(direction="upstream"))
        aliases = b.query_graph.aliases
        for name in ("ro_upstream_entity", "ro_upstream_entity_2",
                     "ro_upstream_data", "ro_upstream_data_2"):
            assert name in aliases


class TestRefocus:
    def test_repoints(self):
        b = q().entity(CLS_A, alias="a").entity(CLS_B, alias="b")
        assert b.query_graph.current_pointer == 1
        assert b.refocus("a").query_graph.current_pointer == 0

    def test_unknown_alias(self):
        with pytest.raises(ValueError):
            q().entity(CLS_A, alias="a").refocus("nope")


class TestIncludeConnectionPoints:
    def test_default_includes_cp_union(self):
        s = q().entity(CLS_A, alias="ro").measurement(alias="m").to_sparql()
        assert "hasConnectionPoint" in s and "UNION" in s

    def test_false_drops_cp_alternative(self):
        s = (q().entity(CLS_A, alias="ro")
             .measurement(alias="m", include_connection_points=False).to_sparql())
        assert "hasConnectionPoint" not in s
        assert "?v0 <http://data.ashrae.org/standard223#hasProperty> ?v1 ." in s
        assert "?v0 <http://data.ashrae.org/standard223#actuatedByProperty> ?v1 ." in s

    def test_star_respects_flag(self):
        b = (q().entity(CLS_A, alias="a").entity(CLS_A, alias="b")
             .measurement(frm="*", include_connection_points=False))
        assert all(e.cp_union is False for e in b.query_graph.edges)

    def test_directional_rejects_flag(self):
        base = q().entity(CLS_A, alias="ro")
        with pytest.raises(ValueError, match="only applies to the"):
            base.measurement(direction="upstream", include_connection_points=False)
        with pytest.raises(ValueError, match="only applies to the"):
            base.measurement(direction="upstream", nearest=True,
                             include_connection_points=False)


class TestAliasing:
    def test_alias_names_current_node(self):
        b = q().entity(CLS_A).alias("ro")
        g = b.query_graph
        assert g.aliases["ro"] == 0 and g.aliases_reverse[0] == "ro"
        assert g.current_pointer == 0

    def test_previous_alias_still_resolves(self):
        b = q().entity(CLS_A, alias="a").alias("ro")
        g = b.query_graph
        assert g.aliases["a"] == 0 and g.aliases["ro"] == 0
        assert g.aliases_reverse[0] == "ro"  # display name is the latest

    def test_alias_on_empty_query_errors(self):
        with pytest.raises(ValueError, match="no current node"):
            q().alias("x")

    def test_default_alias_local_name_without_client(self):
        b = q().entity(CLS_A)
        assert b.query_graph.aliases_reverse[0] == "TypeA"  # no client -> no CURIE

    def test_default_alias_text_and_local_name(self):
        from unittest.mock import MagicMock
        client = MagicMock()
        client.resolve.return_value = CLS_A
        client.compact_uri.side_effect = lambda u: "test:" + u.rsplit("#", 1)[-1]
        b = Query(client=client).entity("tank")
        assert b.query_graph.aliases_reverse[0] == "tank"      # the text as given
        b2 = Query(client=client).entity(CLS_A)
        # The local name, not the client's CURIE, so a query without a client agrees.
        assert b2.query_graph.aliases_reverse[0] == "TypeA"

    def test_default_alias_uniquified(self):
        b = q().entity(CLS_A).entity(CLS_A)
        g = b.query_graph
        assert g.aliases_reverse[0] == "TypeA" and g.aliases_reverse[1] == "TypeA_2"

    def test_uri_only_node_keeps_numeric_fallback(self):
        b = q().entity(uri=INST)
        assert b.query_graph.aliases_reverse[0] == "0"


class TestMeasurementFrmList:
    def test_list_attaches_per_named_entity(self):
        b = (q().entity(CLS_A, alias="pump").related(CLS_B, alias="tank", max_depth=1)
             .entity(CLS_A, alias="other")
             .measurement(frm=["pump", "tank"]))
        g = b.query_graph
        assert g.aliases["pump_data"] == 3 and g.aliases["tank_data"] == 4
        assert sorted(g.data_nodes) == [3, 4]
        assert {e.source_id for e in g.edges if e.target_id in g.data_nodes} == {0, 1}

    def test_list_deduplicates(self):
        b = q().entity(CLS_A, alias="pump").measurement(frm=["pump", "pump"])
        assert len(b.query_graph.data_nodes) == 1

    def test_unknown_alias_in_list(self):
        with pytest.raises(ValueError, match="unknown alias 'nope'"):
            q().entity(CLS_A, alias="pump").measurement(frm=["pump", "nope"])

    def test_empty_list(self):
        with pytest.raises(ValueError, match="frm list is empty"):
            q().entity(CLS_A, alias="pump").measurement(frm=[])

    def test_list_with_direction_errors(self):
        with pytest.raises(ValueError, match="only combines with the non-directional"):
            q().entity(CLS_A, alias="pump").measurement(frm=["pump"], direction="upstream")

    def test_attrs_apply_to_all_listed(self):
        qk = "http://qudt.org/vocab/quantitykind/PH"
        b = (q().entity(CLS_A, alias="pump").related(CLS_B, alias="tank", max_depth=1)
             .measurement(frm=["pump", "tank"], quantity_kind=qk))
        g = b.query_graph
        assert all(g.data_nodes[n].filters == {"quantity_kind": qk} for n in g.data_nodes)


class TestDrop:
    def test_drop_pointer_removes_from_select(self):
        b = (q().entity(uri=INST, alias="sys").drop()
             .related(CLS_B, alias="eq", via=[PRED_P]))
        s = b.to_sparql()
        first = s.splitlines()[0]
        assert "?v0" not in first and "?v1" in first
        assert f"VALUES ?v0 {{ <{INST}> }}" in s  # still constrains the pattern

    def test_drop_by_alias_and_multiple(self):
        b = (q().entity(CLS_A, alias="a").entity(CLS_B, alias="b")
             .entity(CLS_A, alias="c").drop("a", "b"))
        first = b.to_sparql().splitlines()[0]
        assert "?v0" not in first and "?v1" not in first and "?v2" in first
        assert b.query_graph.current_pointer == 2  # pointer untouched

    def test_dropped_data_node_hides_internals_too(self):
        b = q().entity(CLS_A, alias="ro").measurement(alias="m").drop()
        first = b.to_sparql().splitlines()[0]
        assert "?ext1" not in first and "?unit1" not in first and "?v1" not in first

    def test_drop_all_errors_at_compile(self):
        b = q().entity(CLS_A, alias="a").drop()
        with pytest.raises(ValueError, match="nothing left to select"):
            b.to_sparql()

    def test_unknown_alias(self):
        with pytest.raises(ValueError, match="unknown column"):
            q().entity(CLS_A, alias="a").drop("nope")

    def test_empty_query_errors(self):
        with pytest.raises(ValueError, match="no current node"):
            q().drop()


class TestMeasurementUri:
    def test_root_measurement_pinned_to_one_point(self):
        q = Query(client=None).measurement(alias="m", uri="urn:ex/p1")
        assert "VALUES ?v0 { <urn:ex/p1> }" in q.to_sparql()

    def test_anchored_measurement_pinned_to_one_point(self):
        q = (Query(client=None).entity(CLS_A, alias="a")
             .measurement(alias="m", uri="urn:ex/p1"))
        sparql = q.to_sparql()
        assert "VALUES ?v1 { <urn:ex/p1> }" in sparql
        assert q.query_graph.current_pointer == 1

    def test_find_all_data_is_the_root_measurement(self):
        from acquirium import Acquirium
        acq = Acquirium(health_timeout=None)
        assert isinstance(acq.find_all_data(), Query)
        assert acq.find_all_data().to_sparql() == acq.query().measurement().to_sparql()
        assert "VALUES ?v0 { <urn:ex/p1> }" in acq.find_all_data(uri="urn:ex/p1").to_sparql()


class TestMeasurementRef:
    R1 = str(compute_stream_uri("hist", "FT_feed"))
    R2 = str(compute_stream_uri("hist", "FT_perm"))

    def test_root_measurement_pinned_to_one_stream(self):
        sparql = q().measurement(alias="m", stream=self.R1).to_sparql()
        assert f"VALUES ?ext0 {{ <{self.R1}> }}" in sparql
        prepareQuery(sparql)

    def test_stream_handles_and_uris_are_deduplicated(self):
        refs = [Stream(self.R1), self.R1, URIRef(self.R2)]
        sparql = q().measurement(alias="m", stream=refs).to_sparql()
        assert f"VALUES ?ext0 {{ <{self.R1}> <{self.R2}> }}" in sparql

    def test_every_data_node_of_a_frm_list_is_pinned(self):
        b = (q().entity(CLS_A, alias="a").entity(CLS_A, alias="b")
             .measurement(frm=["a", "b"], stream=self.R1))
        sparql = b.to_sparql()
        for nid in b.query_graph.data_nodes:
            assert f"VALUES ?ext{nid} {{ <{self.R1}> }}" in sparql
        prepareQuery(sparql)

    def test_directional_measurement_keeps_the_refs(self):
        b = q().entity(CLS_A, alias="a").measurement(direction="downstream", stream=self.R1)
        (info,) = b.query_graph.data_nodes.values()
        assert info.refs == (self.R1,)

    def test_refs_survive_later_attribute_filters(self):
        b = q().measurement(alias="m", stream=self.R1).where(type="urn:test#Sensor")
        assert b.query_graph.data_nodes[0].refs == (self.R1,)

    def test_empty_list_matches_nothing(self):
        sparql = q().measurement(alias="m", stream=[]).to_sparql()
        assert "VALUES ?ext0 {  }" in sparql
        prepareQuery(sparql)

    def test_no_ref_no_values(self):
        assert "VALUES ?ext" not in q().measurement(alias="m").to_sparql()

    @pytest.mark.parametrize("bad", ["FT_feed", "hist:FT_feed", "urn:x> } ?s ?p ?o {", 3])
    def test_non_uris_and_sparql_breaking_text_rejected(self, bad):
        with pytest.raises(ValueError, match="stream must be stream URIs"):
            q().measurement(alias="m", stream=bad)

    def test_to_dict_carries_the_refs(self):
        (node,) = q().measurement(alias="m", stream=self.R1).to_dict()["data_nodes"]
        assert node["refs"] == [self.R1]


class TestMetadataCompaction:
    def test_curies_computed_once_per_distinct_value(self):
        from unittest.mock import MagicMock
        client = MagicMock()
        client.sparql_query.return_value = {
            "columns": ["v0", "v1"],
            "rows": [["urn:t#a1", "urn:t#p1"], ["urn:t#a1", "urn:t#p2"],
                     ["urn:t#a2", "urn:t#p1"], ["urn:t#a2", None]],
            "datatypes": [["iri", "iri"]] * 3 + [["iri", None]],
        }
        client.compact_uri.side_effect = lambda u: "t:" + str(u).rsplit("#", 1)[-1]
        meta = Query(client=client).entity(CLS_A, alias="a").measurement(alias="m").metadata()
        assert meta.columns == ["a", "m"]
        assert sorted(meta["a"].to_list()) == ["t:a1", "t:a1", "t:a2", "t:a2"]
        assert meta["m"].null_count() == 1
        assert client.compact_uri.call_count == 4          # a1, a2, p1, p2, not 8 cells


class TestProperty:
    HAS_REF = "<https://brickschema.org/schema/Brick/ref#hasExternalReference>"
    HAS_PROPERTY = "<http://data.ashrae.org/standard223#hasProperty>"

    def test_root_form_selects_every_property(self):
        b = q().property()
        g = b.query_graph
        assert g.nodes[0].constraints == {"is_property_node": True}
        assert g.aliases["property"] == 0 and not g.data_nodes and not g.edges
        sparql = b.to_sparql()
        prepareQuery(sparql)
        assert "subClassOf>* <http://data.ashrae.org/standard223#Property>" in sparql
        assert f"?v0_pown {self.HAS_PROPERTY} ?v0" in sparql
        assert f"?v0 {self.HAS_REF} ?v0_pext" in sparql
        assert "FILTER(isIRI(?v0))" in sparql
        assert "EXISTS" not in sparql

    @pytest.mark.parametrize("has_stream, clause", [(True, "FILTER EXISTS"), (False, "FILTER NOT EXISTS")])
    def test_has_stream_filters_on_the_stream_link(self, has_stream, clause):
        b = q().property(has_stream=has_stream)
        assert b.query_graph.nodes[0].constraints == {"is_property_node": True, "has_stream": has_stream}
        sparql = b.to_sparql()
        prepareQuery(sparql)
        assert f"{clause} {{ ?v0 {self.HAS_REF} ?v0_pstream . }}" in sparql

    def test_has_stream_must_be_a_bool(self):
        with pytest.raises(ValueError, match="has_stream must be True, False or None"):
            q().property(has_stream="no")

    def test_after_an_entity_selects_its_properties(self):
        b = q().entity(CLS_A, alias="a").property(has_stream=False)
        g = b.query_graph
        assert g.aliases["a_property"] == 1 and g.current_pointer == 1
        assert g.edges[0].relation_name == "property"
        sparql = b.to_sparql()
        prepareQuery(sparql)
        assert f"?v0 {self.HAS_PROPERTY} ?v1" in sparql
        assert "hasConnectionPoint" in sparql

    def test_include_connection_points_false_keeps_own_properties(self):
        sparql = q().entity(CLS_A, alias="a").property(include_connection_points=False).to_sparql()
        prepareQuery(sparql)
        assert "hasConnectionPoint" not in sparql

    def test_uri_pins_one_property(self):
        sparql = q().property(uri=INST).to_sparql()
        assert f"VALUES ?v0 {{ <{INST}> }}" in sparql

    def test_a_measurement_cannot_be_the_source(self):
        with pytest.raises(ValueError, match="source node is a measurement"):
            q().measurement().property()

    def test_summary_names_the_node(self):
        assert repr(q().property(has_stream=False)) == "Query\n  property: property, without a stream"
        assert repr(q().entity(CLS_A, alias="a").property()) == (
            "Query\n  a: entity, TypeA\n  a_property: property, of a")


class TestDisplay:
    def _client(self, rows):
        from unittest.mock import MagicMock
        client = MagicMock()
        client.sparql_query.return_value = {"columns": ["v0"], "rows": [[row] for row in rows],
                                            "datatypes": [["iri"]] * len(rows)}
        client.compact_uri.side_effect = lambda u: "t:" + str(u).rsplit("#", 1)[-1]
        return client

    def test_repr_is_a_summary_and_does_not_contact_the_server(self):
        client = self._client(["urn:t#a1"])
        query = Query(client=client).entity(CLS_A, alias="a").measurement(alias="m")
        assert repr(query) == "Query\n  a: entity, TypeA\n  m: measurement, of a"
        assert client.mock_calls == []

    def test_repr_of_an_empty_query(self):
        assert repr(q()) == str(q()) == "Query (empty)"

    def test_str_adds_the_first_five_matches(self):
        client = self._client([f"urn:t#a{i}" for i in range(7)])
        text = str(Query(client=client).entity(CLS_A, alias="a"))
        assert text.startswith("Query\n  a: entity, TypeA\n7 matches, first 5:\n")
        assert "t:a4" in text and "t:a5" not in text

    def test_str_runs_the_query_once(self):
        client = self._client(["urn:t#a1"])
        query = Query(client=client).entity(CLS_A, alias="a")
        str(query), str(query), query._repr_html_()
        assert client.sparql_query.call_count == 1

    def test_str_without_matches(self):
        text = str(Query(client=self._client([])).entity(CLS_A, alias="a"))
        assert text == "Query\n  a: entity, TypeA\n0 matches"

    def test_str_survives_a_failing_server(self):
        client = self._client([])
        client.sparql_query.side_effect = ConnectionError("down")
        text = str(Query(client=client).entity(CLS_A, alias="a"))
        assert text == "Query\n  a: entity, TypeA\n(preview unavailable: ConnectionError)"

    def test_html_escapes_the_summary_and_holds_the_table(self):
        html = Query(client=self._client(["urn:t#a1"])).entity(CLS_A, alias="a")._repr_html_()
        assert html.startswith("<pre>Query\n  a: entity, TypeA\n1 match:</pre>")
        assert "<table" in html and "t:a1" in html


class _Resolver:
    """Answers text resolution the way a client would, and counts the calls."""

    TEXTS = {"pump": "urn:test#Pump", "part of": "urn:test#partOf"}
    FIELDS = {"power": "urn:test#Power", "W": "urn:test#Watt"}

    def __init__(self):
        self.calls = []

    def resolve(self, query, kind=None, *, min_score=0.5, **_):
        self.calls.append(query)
        if isinstance(query, dict):
            return {name: self.FIELDS.get(text) for name, (text, _) in query.items()}
        return self.TEXTS.get(query)

    def expand_uri(self, text):
        if text == "test:x1":
            return INST
        raise ValueError(f"Cannot expand {text!r}")


class TestUnresolvedText:
    """A query built without a client keeps its text until ``bind``."""

    def test_text_is_kept_and_bound_later(self):
        query = (q().entity("pump", alias="pump").related(CLS_B, alias="b", via=["^part of"])
                 .measurement(frm="pump", alias="power", quantity_kind="power", unit="W"))
        assert query.unresolved == ("pump", "part of", "power", "W")
        assert query.query_graph.aliases["pump"] == 0  # the shape is already there

        resolver = _Resolver()
        bound = query.bind(resolver)
        assert bound.unresolved == () and bound.client is resolver
        sparql = bound.to_sparql()
        for uri in ("urn:test#Pump", "urn:test#Power", "urn:test#Watt"):
            assert f"<{uri}>" in sparql
        assert "^urn:test#partOf" in str(bound.query_graph.edges)
        # Sibling attribute values resolve in one joint call, as with a client.
        assert [call for call in resolver.calls if isinstance(call, dict)] == [
            {"quantity_kind_0": ("power", "quantity_kind"), "unit_0": ("W", "unit")},
        ]
        assert query.unresolved  # bind returns a new query

    def test_bind_raises_what_the_builder_would_have(self):
        with pytest.raises(ValueError, match="Could not resolve 'pmup' as class"):
            q().entity("pmup").bind(_Resolver())
        with pytest.raises(ValueError, match="Could not resolve 'watts' as unit for attribute 'unit'"):
            q().measurement(unit="watts").bind(_Resolver())
        with pytest.raises(ValueError, match="Invalid URI or CURIE 'nope:x' for parameter 'uri'"):
            q().entity(uri="nope:x").bind(_Resolver())
        assert q().entity(uri="test:x1").bind(_Resolver()).query_graph.nodes[0].constraints["instance_uri"] == INST

    def test_an_id_curie_expands_when_bound_and_otherwise_matches_as_given(self):
        query = q().entity(CLS_B, alias="b").where(id="test:x1")
        assert query.unresolved == ("test:x1",)
        (node,) = query.bind(_Resolver()).query_graph.nodes.values()
        assert node.constraints["attrs"]["id"] == ["test:x1", INST]
        # A value that only looks like a CURIE is kept as it is.
        (node,) = q().entity(CLS_B, alias="b").where(id="pump:1").bind(_Resolver()).query_graph.nodes.values()
        assert node.constraints["attrs"]["id"] == ["pump:1", "pump:1"]

    def test_a_class_uri_names_its_node_by_local_name_with_or_without_a_client(self):
        assert list(q().entity("urn:test#Pump").query_graph.aliases) == ["Pump"]

    def test_unresolved_text_is_a_typed_value_until_bound(self):
        query = q().entity(CLS_B, alias="b").related(CLS_A, alias="a", via=["^part of"])
        terms = [p for edge in query.query_graph.edges for p in edge.predicates or ()
                 if isinstance(p, Unresolved)]
        assert [(term.text, term.inverted) for term in terms] == [("part of", True)]
        # Equal queries are equal before binding, as they are after.
        assert query.query_graph == q().entity(CLS_B, alias="b").related(
            CLS_A, alias="a", via=["^part of"]).query_graph
        with pytest.raises(ValueError, match="names 'part of', which only a client can resolve"):
            query.to_sparql()

    def test_uris_need_no_binding(self):
        query = q().entity(CLS_A, alias="a").measurement(alias="m")
        assert query.unresolved == ()
        assert query.bind(_Resolver()).to_sparql() == query.to_sparql()

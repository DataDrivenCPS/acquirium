"""Graph reads that registration, metadata writes and queries share.

``GraphReads`` resolves text, CURIEs and URIs and reads a property's
metadata. It owns no connection: its host supplies the primitives
``sparql_query``, ``graph_version``, ``_resolve_text``, ``_resolve_texts``,
``get_conversion_factors``, ``metadata_documents``, ``namespace_manager``
and ``sparql_update``. ``AcquiriumClient`` supplies them over HTTP, and
``registration.ManagerReads`` in process from a ``Manager``, so the client
and the server read the graph the same way.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
import re
from typing import Any, Optional

from rdflib import URIRef
from rdflib.namespace import RDFS

from acquirium.Client.explore.attributes import REGISTRY, RESOLVE_MIN_SCORE, raw_predicate
from acquirium.Client.metadata import plan_write, update_text
from acquirium.internals.internals_namespaces import DATA_SOURCE, HAS_EXTERNAL_REFERENCE
from acquirium.internals.models import looks_like_uri
from acquirium.Storage.graph_registry import METADATA_SOURCE_ID
from acquirium.StreamMetadata import POINT_FIELD_KINDS, POINT_FIELD_PREDICATES

_CURIE = re.compile(r"[A-Za-z_][\w.-]*:[^\s:]+")


def builtin_removal(nodes: Mapping[str, Iterable[str]]) -> str:
    """A SPARQL update removing built-in keys from nodes, ``{node: [key]}``:
    every predicate the key is read from, and the text it was resolved from."""
    ops = []
    for node, keys in nodes.items():
        predicates = [
            pred for key in dict.fromkeys(keys)
            for pred in (*REGISTRY[key].predicates, raw_predicate(key))
        ]
        if predicates:
            terms = " || ".join(f"?p = <{pred}>" for pred in predicates)
            ops.append(f"DELETE {{ <{node}> ?p ?o }}\nWHERE {{\n  <{node}> ?p ?o .\n  FILTER({terms})\n}}")
    return " ;\n".join(ops)


class GraphReads:
    """Graph reads shared by stream registration, metadata writes and queries.

    The host supplies the primitives the module overview lists.
    """

    def resolve_fields(self, record: Mapping[str, tuple[Any, Optional[str]]], *,
                       min_score: float = 0.5) -> dict[str, Optional[str]]:
        """``{label: URI or None}`` for ``{label: (text, kind)}``, resolved jointly.

        ``None`` stays ``None``; URIs and CURIEs with a bound prefix pass
        through without text matching, so only the rest reach the resolver.
        """
        out: dict[str, Optional[str]] = {}
        texts: dict[str, tuple[str, Optional[str]]] = {}
        for name, (text, kind) in record.items():
            if text is None:
                out[name] = None
            elif looks_like_uri(text):
                out[name] = str(text)
            elif (expanded := self._expand_curie(str(text))) is not None:
                out[name] = expanded
            else:
                texts[name] = (str(text), kind)
        if texts:
            out.update(self._resolve_texts(texts, min_score))
        return out

    def _expand_curie(self, text: str) -> Optional[str]:
        """Expand ``prefix:local`` when the server binds the prefix, else None."""
        if not _CURIE.fullmatch(text):
            return None
        prefix = text.split(":", 1)[0]
        nm = self.namespace_manager()
        if nm.store.namespace(prefix) is None:
            return None
        return str(nm.expand_curie(text))

    def _namespace_uris(self) -> tuple[str, ...]:
        """The namespace URIs the server binds:
        a URI-looking metadata value under one of them is written as a URI
        (see :func:`acquirium.Client.metadata.to_term`)."""
        return tuple(str(ns) for _, ns in self.namespace_manager().namespaces())

    def compact_uri(self, item: str|URIRef) -> str:
        """Return ``prefix:local`` for a URI using bound namespaces.

        Longest-prefix match against ``list_namespaces``. Falls back to the
        bare local name (``strip_namespace``) when no prefix is bound, and
        passes non-URI strings through unchanged.
        """
        s = str(item)
        nm = self.namespace_manager()
        try:
            return nm.curie(s, generate=True)
        except Exception:
            raise ValueError(f"Cannot compact '{s}': no matching namespace for URI and not a valid URI format")

    def expand_uri(self, text: Any) -> str:
        """Expand a ``prefix:local`` CURIE to a full URI using bound namespaces.

        Accepts a CURIE only: a full URI (``urn:``, ``http://``, ...) or an
        unbound prefix raises ``ValueError``. Non-string inputs are cast to
        ``str``. Use :meth:`node_uri` where either form is acceptable.
        """
        s = str(text)
        nm = self.namespace_manager()
        try:
            return str(nm.expand_curie(s))
        except Exception:
            raise ValueError(f"Cannot expand '{s}': no matching namespace for CURIE and not a full URI")

    def node_uri(self, text: Any) -> str:
        """A node given as a full URI or a bound CURIE, as a full URI string."""
        s = str(text)
        return s if looks_like_uri(s) else self.expand_uri(s)

    def resolve(
        self,
        query: "str | dict[str, tuple[Any, Optional[str]]]",
        kind: Optional[str] = None,
        *,
        top_k: int = 1,
        min_score: float = 0.5,
        context: Optional[list[str]] = None,
    ) -> "Optional[str] | list[dict] | dict[str, Optional[str]]":
        """Resolve free text to ontology/QUDT URIs — the one resolution method.

        Three forms, chosen by the input:

        - ``resolve("mg/l", "unit")`` -> best URI or ``None``. Values that
          already look like URIs pass through unchanged, and CURIEs with a
          prefix bound on the server expand without text matching.
        - ``resolve("mg/l", "unit", top_k=3)`` -> ranked candidate dicts
          (``uri``/``score``/``match_stage``/...), for disambiguation UIs and
          debugging what a text almost matched.
        - ``resolve({"eu": ("gal/min", "unit"), "qty": ("flow", "quantity_kind")})``
          -> ``{label: URI-or-None}``; the fields are resolved **jointly**, so
          a confident sibling disambiguates an ambiguous one. Labels are
          echoed back unchanged; ``kind`` comes from each tuple.

        ``context`` (single-text form only) is an optional list of
        already-chosen URIs used to break symbol ambiguity.
        """
        if isinstance(query, dict):
            return self.resolve_fields(query, min_score=min_score)

        text = str(query)
        uri = text if looks_like_uri(text) else self._expand_curie(text)
        if uri is not None:
            if top_k == 1:
                return uri
            return [{"uri": uri, "kind": kind, "score": 1.0, "match_stage": "passthrough"}]
        matches = self._resolve_text(text, kind, top_k, min_score, context)
        if top_k == 1:
            return matches[0]["uri"] if matches else None
        return matches

    def resolve_property_metadata(
        self, fields: dict[str, Any], min_score: float = 0.6
    ) -> dict[str, str | None]:
        """Resolve the semantic metadata of a single point/property.

        ``fields`` maps known semantic field names to a raw value::

            client.resolve_property_metadata({
                "unit": "gal/min",
                "quantity_kind": "flow rate",
                "medium": "water",
            })
            # -> {"unit": "http://qudt.org/vocab/unit/GAL_US-PER-MIN",
            #     "quantity_kind": ".../quantitykind/VolumeFlowRate",
            #     "medium": "https://watermetadata.org/ontology/watr#Water"}

        The field name *is* the role — no ``kind`` to supply, no label, no
        tuple. Recognised fields (``unit``, ``quantity_kind``, ``medium``,
        ``substance``) resolve against their vocabulary; any other field is
        resolved across all kinds. Related fields reinforce each other (a
        quantity kind disambiguates an ambiguous unit and vice versa).
        Values that already look like URIs / ``URIRef`` / ``None`` pass
        through. Returns ``{field: uri-or-None}``.

        This is the preferred entry point for drivers and stream
        registration. For arbitrary labels and explicit kinds use
        ``AcquiriumClient.resolve`` directly.
        """
        record = {
            name: (value, POINT_FIELD_KINDS.get(name))
            for name, value in fields.items()
        }
        try:
            return self.resolve_fields(record, min_score=min_score)
        except Exception:
            return {name: None for name in record}

    def _resolve_one(self, text: str, kind: str) -> Optional[str]:
        """Resolve one text value of the given kind to a URI, or None."""
        return self.resolve_fields({"v": (text, kind)}, min_score=RESOLVE_MIN_SCORE).get("v")

    def _units_compatible(self, from_unit: Any, to_unit: Any) -> bool:
        """True when the server can convert between the two unit URIs."""
        try:
            factors = self.get_conversion_factors(str(from_unit), str(to_unit))
            return bool(factors.get("compatible"))
        except Exception:
            return False

    def _property_metadata(self, property_uri: str) -> dict[str, "str | None"]:
        """Return the semantic metadata a point already has in the graph.

        Keys match the stream-registration field names (``unit``,
        ``quantity_kind``, ``medium``, ``substance``, ``data_source``);
        a field the point lacks maps to ``None``. Returns ``{}`` for a
        point the graph does not know at all.
        """
        fields = {**POINT_FIELD_PREDICATES, "data_source": DATA_SOURCE}
        select = " ".join(f"?{name}" for name in fields)
        optionals = "\n".join(
            f"            OPTIONAL {{ <{property_uri}> <{pred}> ?{name} . }}"
            for name, pred in fields.items()
        )
        sparql = f"SELECT {select} WHERE {{\n{optionals}\n        }}"
        result = self.sparql_query(sparql)
        rows = result.get("rows") or []
        if not rows:
            return {}
        return dict(zip(result["columns"], rows[0]))

    def _builtin_values(self, property_uri: str) -> dict[str, set[str]]:
        """``{key: {value, ...}}`` for the unit, quantity kind, medium and
        substance of a property, read from every predicate the key has
        (``insert_metadata`` writes the medium of a property with another
        predicate than a registration does)."""
        keys = {
            pred: key for key in POINT_FIELD_PREDICATES for pred in REGISTRY[key].predicates
        }
        terms = " ".join(f"<{pred}>" for pred in keys)
        result = self.sparql_query(
            f"SELECT ?p ?o WHERE {{ VALUES ?p {{ {terms} }} <{property_uri}> ?p ?o . }}",
            include_dependencies=False,
        )
        found: dict[str, set[str]] = {}
        for pred, value in result.get("rows") or []:
            found.setdefault(keys[str(pred)], set()).add(str(value))
        return found

    def _stream_properties(self, stream_uris: Iterable[str]) -> dict[str, list[str]]:
        """``{stream_uri: [property_uri, ...]}`` for the streams the graph
        links to a property; a stream without one is left out."""
        uris = list(dict.fromkeys(str(u) for u in stream_uris))
        found: dict[str, list[str]] = {}
        for i in range(0, len(uris), 500):
            chunk = " ".join(f"<{u}>" for u in uris[i:i + 500])
            result = self.sparql_query(
                f"SELECT DISTINCT ?s ?p WHERE {{ VALUES ?s {{ {chunk} }} "
                f"?p <{HAS_EXTERNAL_REFERENCE}> ?s . }}",
                include_dependencies=False,
            )
            for stream_uri, property_uri in result.get("rows") or []:
                found.setdefault(str(stream_uri), []).append(str(property_uri))
        return {uri: sorted(properties) for uri, properties in found.items()}

    def _node_labels(self, node_uris: Iterable[str]) -> dict[str, list[str]]:
        """``{node_uri: [label, ...]}``, sorted; a node without a label is
        left out."""
        uris = list(dict.fromkeys(str(u) for u in node_uris))
        found: dict[str, list[str]] = {}
        for i in range(0, len(uris), 500):
            chunk = " ".join(f"<{u}>" for u in uris[i:i + 500])
            result = self.sparql_query(
                f"SELECT DISTINCT ?n ?label WHERE {{ VALUES ?n {{ {chunk} }} "
                f"?n <{RDFS.label}> ?label . }}",
                include_dependencies=False,
            )
            for node, label in result.get("rows") or []:
                found.setdefault(str(node), []).append(str(label))
        return {uri: sorted(labels) for uri, labels in found.items()}

    def _plan_metadata(self, records: Mapping[str, Mapping[str, Any]],
                       roles: Mapping[str, str]) -> list:
        """One :class:`~acquirium.Client.metadata.Write` per node, planned
        before anything is written so a bad key or a value that does not
        resolve fails the whole call."""
        namespaces = self._namespace_uris() if records else ()
        return [plan_write(uri, values, role=roles[uri], resolve=self._resolve_one,
                           namespaces=namespaces)
                for uri, values in records.items()]

    def _write_metadata(self, writes: list) -> dict[str, Any]:
        """Apply planned writes as one update to the metadata source graph."""
        update = update_text(writes)
        if not update:
            return {"ok": True}
        return self.sparql_update(update, source_id=METADATA_SOURCE_ID)

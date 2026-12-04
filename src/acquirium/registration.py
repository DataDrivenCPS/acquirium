"""Stream registration, planned and applied on the server.

Registering a stream links its ``source_id``/``stream_name`` reference to a
property in the graph, records its kind, unit and label, and, when a stream
first registered on its own is later given a plant property, moves what its
generated property held onto that property. This module owns that logic.

Reads. ``GraphReads`` holds the graph reads that registration, metadata
writes and queries share: resolving text, CURIEs and URIs, and reading a
property's metadata. Its host supplies the primitives: ``sparql_query``,
``graph_version``, ``_resolve_text``, ``_resolve_texts``,
``get_conversion_factors``, ``metadata_documents``, ``namespace_manager``
and ``sparql_update``. ``AcquiriumClient`` supplies them over HTTP.
``ManagerReads`` supplies the reads in process from a ``Manager``: the
server binds the queries of configured transforms with it, so a reload
never calls the server's own HTTP API. ``Registrar`` extends it with the
writes registration plans.

Flow. A client sends its streams with ``encode_streams`` as plain JSON, with
JSON-LD value objects for rdflib terms and dates, and the server decodes
them with ``decode_streams``.
``Manager.register_streams`` builds a ``Registrar``, which reads what the
graph holds and returns every write the call needs, in order, without
changing anything; a conflict raises before any write. The manager then
applies the writes under the transforms lock, resyncs its stream references and
recompiles transforms once. Registration therefore happens in one place, and the
reference map only changes through writes that resync it.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, datetime
import re
from typing import Any, Optional

from rdflib import Graph, Literal, URIRef
from rdflib.namespace import RDFS, XSD

from acquirium.Client.explore.attributes import REGISTRY, RESOLVE_MIN_SCORE, raw_predicate
from acquirium.Client.metadata import is_uri, plan_write, update_text
from acquirium.internals.internals_namespaces import DATA_SOURCE, HAS_EXTERNAL_REFERENCE
from acquirium.internals.models import compute_stream_uri, looks_like_uri
from acquirium.Storage.graph_registry import METADATA_SOURCE_ID
from acquirium.StreamMetadata import (
    POINT_FIELD_KINDS, POINT_FIELD_PREDICATES, _build_stream_triples, _coerce_resolved,
)

_CURIE = re.compile(r"[A-Za-z_][\w.-]*:[^\s:]+")

# Fields a stream registration already takes at top level; a ``metadata``
# key naming one of them is merged into the stream.
STREAM_FIELDS = frozenset({"unit", "quantity_kind", "medium", "substance", "data_source", "label"})


def encode_streams(streams: Iterable[Mapping[str, Any]]) -> list:
    """Registrations as plain JSON that ``decode_streams`` turns back into the same values.

    Most values are ordinary JSON. The few that need a type use JSON-LD value
    objects: ``{"@id": iri}`` for a ``URIRef``, ``{"@value": text, "@type":
    datatype}`` for a typed ``Literal`` or a date, ``{"@value": text}`` for an
    untyped one, and ``{"@value": text, "@language": tag}`` for a
    language-tagged one. A caller in another
    language sends plain strings and numbers and reaches for these only when
    it needs them.
    """
    return [_encode(dict(stream)) for stream in streams]


def decode_streams(items: Iterable[Any]) -> list[dict[str, Any]]:
    """The registrations ``encode_streams`` sent, with RDF terms and dates restored.

    ``properties`` keys become predicate ``URIRef``s. Raises ``ValueError``
    for anything that is not a list of mappings or holds a malformed value
    object.
    """
    streams = [_decode(item) for item in items]
    if any(not isinstance(stream, dict) for stream in streams):
        raise ValueError("each stream registration must be a mapping")
    for stream in streams:
        if isinstance(stream.get("properties"), dict):
            stream["properties"] = {URIRef(key): value for key, value in stream["properties"].items()}
    return streams


def _encode(value):
    if isinstance(value, URIRef):
        return {"@id": str(value)}
    if isinstance(value, Literal):
        if value.language:
            return {"@value": str(value), "@language": value.language}
        if value.datatype is None:
            # A bare @value keeps an untyped literal text, even when it looks like a URI.
            return {"@value": str(value)}
        return {"@value": str(value), "@type": str(value.datatype)}
    if isinstance(value, datetime):
        return {"@value": value.isoformat(), "@type": str(XSD.dateTime)}
    if isinstance(value, date):
        return {"@value": value.isoformat(), "@type": str(XSD.date)}
    if isinstance(value, Mapping):
        return {str(key): _encode(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_encode(item) for item in value]
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    raise TypeError(f"a stream registration cannot hold {value!r}")


def _decode(item):
    if isinstance(item, list):
        return [_decode(entry) for entry in item]
    if not isinstance(item, dict):
        return item
    # Metadata keys cannot start with "@" (see check_key), so a value object
    # is never mistaken for a user's mapping.
    if "@id" in item or "@value" in item:
        return _value_object(item)
    return {key: _decode(entry) for key, entry in item.items()}


def _value_object(item: dict):
    if set(item) == {"@id"} and isinstance(item["@id"], str):
        return URIRef(item["@id"])
    text = item.get("@value")
    if not isinstance(text, str):
        raise ValueError(f"a value object needs text in @value: {item!r}")
    if set(item) == {"@value"}:
        return Literal(text)
    if set(item) == {"@value", "@language"}:
        return Literal(text, lang=item["@language"])
    if set(item) == {"@value", "@type"}:
        datatype = item["@type"]
        # Dates come back as Python dates, the form metadata values take.
        if datatype == str(XSD.dateTime):
            return datetime.fromisoformat(text)
        if datatype == str(XSD.date):
            return date.fromisoformat(text)
        return Literal(text, datatype=URIRef(datatype))
    raise ValueError(f"unknown value object {item!r}")


def _builtin_removal(nodes: Mapping[str, Iterable[str]]) -> str:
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


def _split_stream_metadata(stream: dict) -> tuple[dict, dict]:
    """Return ``(stream with metadata fields merged in, remaining metadata)``.

    A ``metadata`` key naming a top-level stream field (``unit``, ``label``,
    ...) is the same declaration and merges into the stream; giving both
    with different values is an error. Everything else (user attributes,
    other built-ins) is written on the point by the metadata builder.
    """
    meta = dict(stream.get("metadata") or {})
    merged = {k: v for k, v in stream.items() if k != "metadata"}
    rest: dict = {}
    for key, value in meta.items():
        if key in STREAM_FIELDS:
            current = merged.get(key)
            if current is not None and str(current) != str(value):
                raise ValueError(
                    f"stream gives {key}={current!r} and metadata gives {key}={value!r}")
            merged[key] = value
        else:
            rest[key] = value
    return merged, rest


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


class ManagerReads(GraphReads):
    """``GraphReads`` over a ``Manager``, in process: what a query needs to
    resolve its text and run, without the server's HTTP API."""

    def __init__(self, manager):
        self._manager = manager

    def graph_version(self) -> int:
        return self._manager.graph_version()

    def _resolve_text(self, text, kind, top_k, min_score, context):
        return self._manager.resolve_text(text, kind=kind, top_k=top_k, min_score=min_score, context=context)

    def sparql_query(self, sparql: str, include_dependencies: bool = True, *, wait_for_fresh: bool = False) -> dict:
        from acquirium.Storage.graph_store import sparql_results_to_rows

        serialized = self._manager.sparql_json(
            sparql, include_dependencies=include_dependencies, wait_for_fresh=wait_for_fresh)
        return sparql_results_to_rows(serialized)

    def _resolve_texts(self, texts, min_score):
        matches = self._manager.resolve_record(texts, top_k=1, min_score=min_score)
        return {name: (matches.get(name) or [{}])[0].get("uri") for name in texts}

    def get_conversion_factors(self, from_unit: str, to_unit: str) -> dict:
        return self._manager.get_conversion_factors(from_unit, to_unit)

    def metadata_documents(self, subjects: Iterable[str]) -> dict[str, dict]:
        return self._manager.experiments.metadata.documents(list(subjects))

    def namespace_manager(self):
        return self._manager.namespace_manager()


class Registrar(ManagerReads):
    """Plans stream registrations against a ``Manager``, in process.

    Reads go straight to the manager. Writes are recorded in ``writes``
    instead of applied, and warnings in ``warnings``, for
    ``Manager.register_streams`` to apply and return.
    """

    def __init__(self, manager):
        super().__init__(manager)
        self.writes: list[tuple[str, str, str]] = []
        self.warnings: list[str] = []

    def sparql_query(self, sparql: str, include_dependencies: bool = True, *, wait_for_fresh: bool = True) -> dict:
        # Plan against the last completed registration even if inference is
        # still catching up with its writes.
        return super().sparql_query(sparql, include_dependencies=include_dependencies,
                                    wait_for_fresh=wait_for_fresh)

    def sparql_update(self, update: str, *, source_id: str) -> dict:
        self.writes.append(("update", source_id, update))
        return {"ok": True}

    def insert_graph(self, rdf_graph: str, format: str = "turtle", replace: bool = False, *,
                     source_id: str) -> None:
        # Registration only ever adds Turtle to a source graph. A raise, not an
        # assert, so the check survives python -O.
        if format != "turtle" or replace:
            raise ValueError("registration writes add Turtle to a source graph")
        self.writes.append(("insert", source_id, rdf_graph))

    def warn(self, message: str) -> None:
        self.warnings.append(message)

    def register_streams(self, streams: Iterable[dict[str, Any]]) -> list[tuple[str, str, str]]:
        """Plan one call's registrations and return its graph writes, in order.

        Each write is ``("update", source_id, sparql)`` or ``("insert",
        source_id, turtle)``; ``self.warnings`` collects what the caller should
        hear. Every read and check runs first, so an error leaves nothing
        planned. See ``AcquiriumClient.register_streams`` for what a
        registration means.
        """
        items = [_split_stream_metadata(stream) for stream in streams]
        for stream, _ in items:
            source_id = stream.get("source_id")
            if not isinstance(source_id, str) or not source_id:
                raise ValueError("each stream registration requires a non-empty source_id")
            # a property_uri may be a CURIE, as metadata() prints them
            given = stream.get("property_uri")
            if given is not None and not looks_like_uri(given):
                expanded = self._expand_curie(str(given))
                if expanded is not None:
                    stream["property_uri"] = expanded

        def stream_uri_of(stream: dict) -> Optional[str]:
            if stream.get("stream_name") is None:
                return None
            return str(compute_stream_uri(stream["source_id"], stream["stream_name"]))

        # What the graph already holds for these streams: the properties each
        # one is linked to, and the labels of every property involved.
        linked = self._stream_properties(
            uri for uri in (stream_uri_of(stream) for stream, _ in items) if uri is not None
        )
        nodes: list[str] = []
        for stream, _ in items:
            stream_uri = stream_uri_of(stream)
            if stream.get("property_uri") is not None:
                nodes.append(str(stream["property_uri"]))
            if stream_uri is not None:
                nodes.append(f"{stream_uri}__point")
                nodes.extend(linked.get(stream_uri, []))
        labels = self._node_labels(nodes)

        graphs: dict[str, Graph] = {}
        # the ``metadata`` maps per point; a later stream on the same point
        # wins key by key
        extras: dict[str, dict[str, Any]] = {}
        # properties whose label is being replaced, per source
        relabeled: dict[str, list[str]] = {}
        # generated properties replaced by a plant property, per source
        replaced: dict[str, list[str]] = {}
        # built-in keys of a generated property that get a new value, per
        # source: {source_id: {node: [key, ...]}}
        rewritten: dict[str, dict[str, list[str]]] = {}
        for stream, extra in items:
            source_id = stream["source_id"]
            graph = graphs.setdefault(source_id, Graph())
            stream_uri = stream_uri_of(stream)
            generated = f"{stream_uri}__point" if stream_uri is not None else None
            properties = linked.get(stream_uri, []) if stream_uri is not None else []
            property_uri = stream.get("property_uri")
            carried: dict[str, Any] = {}
            connecting = False
            if property_uri is None and generated not in properties and properties:
                # Already connected: registering again without a property_uri
                # describes the property the stream is connected to.
                if len(properties) > 1:
                    raise ValueError(
                        f"stream {stream['source_id']!r}/{stream['stream_name']!r} is "
                        f"connected to several properties ({', '.join(properties)}); "
                        "pass property_uri to choose one"
                    )
                property_uri = properties[0]
                stream = {**stream, "property_uri": property_uri}
            elif (property_uri is not None and generated in properties
                    and str(property_uri) != generated):
                # Connecting a stream that was registered on its own: the
                # generated property is replaced by the given one, and what
                # was attached to it moves along. A value given in this call
                # wins over the one the generated property had.
                stream, carried = self._carry_generated_property(
                    stream, extra, generated, str(property_uri), labels)
                replaced.setdefault(source_id, []).append(generated)
                connecting = True
            meta = {
                f: stream.get(f)
                for f in POINT_FIELD_KINDS
                if stream.get(f) is not None
            }
            resolved = self.resolve_property_metadata(meta) if meta else {}
            existing = self._property_metadata(str(property_uri)) if property_uri is not None else {}
            if property_uri is None and generated in properties:
                # Registered before, still on its own. The property is
                # Acquirium's, so a new value replaces the old one (as
                # insert_metadata does) instead of being checked against it.
                held = self._builtin_values(generated)
                changed = [
                    f for f in POINT_FIELD_PREDICATES
                    if held.get(f)
                    and (resolved.get(f) is not None or is_uri(stream.get(f)))
                    and held[f] != {str(_coerce_resolved(resolved, f, stream.get(f)))}
                ]
                if changed:
                    rewritten.setdefault(source_id, {})[generated] = changed
            # A property keeps one label per source: a given label replaces
            # the ones this source wrote, and the stream_name default is
            # only used while the generated property has no label.
            node = str(property_uri) if property_uri is not None else generated
            current = labels.get(node, []) if node is not None else []
            if stream.get("label") is None:
                if property_uri is None and current:
                    stream = {**stream, "label": current[0]}
            elif current != [str(stream["label"])]:
                relabeled.setdefault(source_id, []).append(str(node))
            try:
                subj = _build_stream_triples(graph, stream, resolved, existing, self._units_compatible, self.warn)
            except ValueError as exc:
                if not connecting:
                    raise
                raise ValueError(
                    f"{exc}. The stream's value comes from its earlier registration; "
                    "pass the key in this call to say which value is right"
                ) from None
            moved = {**carried, **extra}
            if moved:
                extras.setdefault(str(subj), {}).update(moved)
        writes = self._plan_metadata(extras, dict.fromkeys(extras, "data"))
        for source_id, graph in graphs.items():
            if relabeled.get(source_id):
                self.sparql_update(
                    " ;\n".join(
                        f"DELETE WHERE {{ <{node}> <{RDFS.label}> ?label }}"
                        for node in dict.fromkeys(relabeled[source_id])
                    ),
                    source_id=source_id,
                )
            removal = _builtin_removal(rewritten.get(source_id, {}))
            if removal:
                self.sparql_update(removal, source_id=source_id)
        # A value insert_metadata wrote on a generated property is replaced
        # as well, so the property is left with the one value of this call.
        own = {
            node: keys for nodes in rewritten.values() for node, keys in nodes.items()
        }
        for source_id, nodes in relabeled.items():
            for node in nodes:
                if node.endswith("__point"):
                    own.setdefault(node, [])
                    own[node] = [*own[node], "label"]
        removal = _builtin_removal(own)
        if removal:
            self.sparql_update(removal, source_id=METADATA_SOURCE_ID)
        for source_id, graph in graphs.items():
            if len(graph):
                self.insert_graph(
                    graph.serialize(format="turtle"),
                    format="turtle",
                    replace=False,
                    source_id=source_id,
                )
        # Same map and same update as insert_metadata: each key is replaced
        # in the metadata graph, so registering again with a changed value
        # leaves only the new one. Runs after the stream triples, which make
        # the point a node the metadata graph may describe.
        self._write_metadata(writes)
        # Last, so a failure above leaves the generated properties in place.
        for source_id, generated_nodes in replaced.items():
            removal = " ;\n".join(
                f"DELETE WHERE {{ <{node}> ?p ?o }}" for node in dict.fromkeys(generated_nodes)
            )
            self.sparql_update(removal, source_id=source_id)
            self.sparql_update(removal, source_id=METADATA_SOURCE_ID)
        return self.writes

    def _carry_generated_property(
        self, stream: dict, extra: dict, generated: str, property_uri: str,
        labels: Mapping[str, list[str]],
    ) -> tuple[dict, dict[str, Any]]:
        """What moves from a stream's generated property to ``property_uri``.

        Returns the stream with the generated property's built-in fields
        filled in where the call gave none, and the keys of its own to write
        on ``property_uri``. Where both properties have a value and the two
        differ, ``property_uri`` keeps its own and a warning says so. The
        unit, quantity kind and medium are the exception: they are carried
        regardless, so the checks of a registration with a ``property_uri``
        apply to them and a mismatch raises.
        """
        from acquirium.Metadata import dumps

        def kept(key: str, ours: Any, theirs: Any) -> None:
            self.warn(
                f"{key!r} of stream {stream['source_id']!r}/{stream['stream_name']!r} "
                f"is not moved: <{property_uri}> has {theirs!r}, the stream had "
                f"{ours!r}. Use insert_metadata() to change it"
            )

        stream = dict(stream)
        had = self._property_metadata(generated)
        has = self._property_metadata(property_uri)
        for field in (*POINT_FIELD_KINDS, "data_source"):
            value = had.get(field)
            if stream.get(field) is not None or value is None:
                continue
            current = has.get(field)
            if (field in ("substance", "data_source") and current is not None
                    and str(current) != str(value)):
                kept(field, value, current)
                continue
            stream[field] = URIRef(str(value)) if field in POINT_FIELD_KINDS else value
        # The default label is the stream_name, which names the generated
        # property only; a label that was given moves when the property has none.
        if stream.get("label") is None and not labels.get(property_uri):
            given = [label for label in labels.get(generated, []) if label != stream.get("stream_name")]
            if given:
                stream["label"] = given[0]
        documents = self.metadata_documents([generated, property_uri])
        ours, theirs = documents.get(generated, {}), documents.get(property_uri, {})
        carried: dict[str, Any] = {}
        for key, value in ours.items():
            if key in STREAM_FIELDS or key in extra:
                continue
            if key not in theirs:
                carried[key] = value
            elif dumps(theirs[key]) != dumps(value):
                kept(key, value, theirs[key])
        return stream, carried

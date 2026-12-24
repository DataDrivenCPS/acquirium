"""Stream registration, planned and applied on the server.

Registering a stream links its ``source_id``/``stream_name`` reference to a
property in the graph, records its kind, unit and label, and, when a stream
first registered on its own is later given a plant property, moves what its
generated property held onto that property. This module owns that logic.

Reads. ``ManagerReads`` supplies ``graph_reads.GraphReads`` in process from a
``Manager``: the server binds the queries of configured transforms with it,
so a reload never calls the server's own HTTP API. ``Registrar`` extends it
with the writes registration plans.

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

from collections.abc import Callable, Iterable, Mapping
from datetime import date, datetime
from typing import Any, Optional

from rdflib import Graph, Literal, URIRef
from rdflib.namespace import RDFS, XSD

from acquirium.Client.explore.attributes import REGISTRY
from acquirium.Client.metadata import is_uri, update_text
from acquirium.graph_reads import GraphReads, builtin_removal
from acquirium.internals.internals_namespaces import DATA_SOURCE
from acquirium.internals.models import compute_stream_uri, looks_like_uri
from acquirium.Storage.graph_registry import METADATA_SOURCE_ID
from acquirium.StreamMetadata import (
    POINT_FIELD_KINDS, POINT_FIELD_PREDICATES, _build_stream_triples, _coerce_resolved,
)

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


def _split_stream_metadata(stream: dict) -> tuple[dict, dict]:
    """Return ``(stream with metadata fields merged in, remaining metadata)``.

    A ``metadata`` key naming a top-level stream field (``unit``, ``label``,
    ...) is the same declaration and merges into the stream; giving both
    with different values is an error. Everything else (user attributes,
    other built-ins) is written on the point by the metadata builder.
    """
    if "point_uri" in stream or "ref_name" in stream:
        raise ValueError("Use property_uri and stream_name for stream registration")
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


class ManagerReads(GraphReads):
    """``GraphReads`` over a ``Manager``, in process: what a query needs to
    resolve its text and run, without the server's HTTP API."""

    def __init__(self, manager, *, published_only=False):
        self._manager = manager
        # Configuration planning must not drain the experiment outbox:
        # publishing queued metadata would change the graph under preview.
        self._published_only = published_only

    def graph_version(self) -> int:
        if self._published_only:
            return self._manager.graph_store.graph_status()["source_version"]
        return self._manager.graph_version()

    def _resolve_text(self, text, kind, top_k, min_score, context):
        return self._manager.resolve_text(text, kind=kind, top_k=top_k, min_score=min_score, context=context)

    def sparql_query(self, sparql: str, include_dependencies: bool = True, *, wait_for_fresh: bool = False) -> dict:
        from acquirium.Storage.graph_store import sparql_results_to_rows

        query = self._manager.graph_store.sparql_query_json if self._published_only else self._manager.sparql_json
        serialized = query(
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
    """Validate and plan stream registrations against the server's graph."""

    def sparql_query(self, sparql: str, include_dependencies: bool = True, *, wait_for_fresh: bool = True) -> dict:
        # Include the last registration even while inference catches up.
        return super().sparql_query(sparql, include_dependencies=include_dependencies,
                                    wait_for_fresh=wait_for_fresh)

    def plan(
        self, streams: Iterable[dict[str, Any]]
    ) -> tuple[list[tuple[str, Graph | str]], list[str]]:
        """Return ordered writes and warnings after validating the batch.

        Each write pairs a source ID with triples to add or a SPARQL update.

        A stream whose unit was explicitly corrected keeps it: a unit given
        here that differs is left out of the registration, and
        ``unit_conflicts`` lists the stream, the unit supplied and the unit
        kept (None for a cleared unit). See ``acquirium.Server.units``.
        """
        from acquirium.Server.units import corrections

        warnings: list[str] = []
        self.unit_conflicts: list[dict[str, Any]] = []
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

        corrected = corrections(self._manager, (
            uri for uri in (stream_uri_of(stream) for stream, _ in items) if uri is not None))
        if corrected:
            items = [(self._keep_correction(stream, corrected, warnings.append), extra) for stream, extra in items]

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
                    stream, extra, generated, str(property_uri), labels, warnings.append)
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
                subj = _build_stream_triples(graph, stream, resolved, existing, self._units_compatible, warnings.append)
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
        metadata_update = update_text(self._plan_metadata(extras, dict.fromkeys(extras, "data")))
        writes: list[tuple[str, Graph | str]] = []
        for source_id in graphs:
            if relabeled.get(source_id):
                removal = " ;\n".join(
                    f"DELETE WHERE {{ <{node}> <{RDFS.label}> ?label }}"
                    for node in dict.fromkeys(relabeled[source_id])
                )
                writes.append((source_id, removal))
            removal = builtin_removal(rewritten.get(source_id, {}))
            if removal:
                writes.append((source_id, removal))
        # A value insert_metadata wrote on a generated property is replaced
        # as well, so the property is left with the one value of this call.
        own = {
            node: keys for nodes in rewritten.values() for node, keys in nodes.items()
        }
        for nodes in relabeled.values():
            for node in nodes:
                if node.endswith("__point"):
                    own.setdefault(node, [])
                    own[node] = [*own[node], "label"]
        removal = builtin_removal(own)
        if removal:
            writes.append((METADATA_SOURCE_ID, removal))
        writes.extend((source_id, graph) for source_id, graph in graphs.items() if graph)
        # Insert the points before writing their metadata.
        if metadata_update:
            writes.append((METADATA_SOURCE_ID, metadata_update))
        # Remove generated properties after their replacements are written.
        for source_id, generated_nodes in replaced.items():
            removal = " ;\n".join(
                f"DELETE WHERE {{ <{node}> ?p ?o }}" for node in dict.fromkeys(generated_nodes)
            )
            writes.extend(((source_id, removal), (METADATA_SOURCE_ID, removal)))
        return writes, warnings

    def _keep_correction(self, stream: dict, corrected: Mapping[str, "str | None"],
                         warn: Callable[[str], None]) -> dict:
        """``stream`` without a unit that disagrees with its explicit correction.

        Omitting the unit, or giving the corrected one, is no conflict. A
        registration never acknowledges a correction implicitly: the
        conflict is reported each time until the registration agrees.
        """
        if stream.get("stream_name") is None or stream.get("unit") is None:
            return stream
        ref = str(compute_stream_uri(stream["source_id"], stream["stream_name"]))
        if ref not in corrected:
            return stream
        supplied = stream["unit"]
        resolved = (str(supplied) if isinstance(supplied, URIRef)
                    else self.resolve_property_metadata({"unit": supplied}).get("unit"))
        kept = corrected[ref]
        if resolved is not None and str(resolved) == kept:
            return stream
        self.unit_conflicts.append({"source_id": stream["source_id"], "stream_name": stream["stream_name"],
                                    "supplied": str(resolved or supplied), "retained": kept})
        warn(f"stream {stream['source_id']!r}/{stream['stream_name']!r} keeps its corrected unit "
             f"{f'<{kept}>' if kept else '(none)'}; the registration's {str(supplied)!r} was not applied. "
             "Its readings are still collected as sent")
        return {**stream, "unit": None}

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

    def _carry_generated_property(
        self, stream: dict, extra: dict, generated: str, property_uri: str,
        labels: Mapping[str, list[str]], warn: Callable[[str], None],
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
            warn(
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

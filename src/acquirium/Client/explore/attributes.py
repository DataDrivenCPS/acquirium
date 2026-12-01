"""Declarative attribute registry for the explore query layer.

Each :class:`Attr` maps a user-facing attribute name (``medium``,
``quantity_kind``, ...) to the RDF predicate(s) that express it, the text
resolver kind used to turn free text into URIs, and the node roles it
applies to. The registry is the single source of truth consumed by the
explore compiler (``compile.py``) and the ``where()`` resolution layer.

Built-in attributes live in :data:`REGISTRY`. User attributes written by
``insert_metadata`` are discovered from the graph: every predicate under
``urn:acquirium:attr#`` is one, named by its local part (the flattened leaf
path, ``product_info.year``). A list index segment (``tags.0``) is also
offered collapsed (``tags``: every index at once), which is how a bare
comparison on a list means "some element". :class:`Registry` is the view a
``Query`` reads: the built-ins plus what the connected server holds, cached
per graph version.
"""
from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Dict, Iterator, Optional

from rdflib.namespace import RDF, RDFS

from acquirium.internals.internals_namespaces import (
    ACQUIRIUM_ATTR_NS,
    CONNECTION_POINT,
    DATA_SOURCE,
    HAS_ENUMERATION_KIND,
    HAS_MEDIUM,
    HAS_QUANTITY_KIND,
    HAS_UNIT,
    IS_DISCONNECTED,
    OF_MEDIUM,
    OF_SUBSTANCE,
    PRODUCED_BY,
    OUTPUT_PORT,
    WATR,
)

ENTITY = frozenset({"entity"})
DATA = frozenset({"data"})
BOTH = ENTITY | DATA


@dataclass(frozen=True)
class Not:
    """Negation marker: match only nodes where the attribute value is absent.

    Example::

        q.where(medium=Not("brine"))   # FILTER NOT EXISTS in SPARQL
    """

    value: Any


@dataclass(frozen=True)
class Attr:
    """One queryable attribute.

    - ``predicates``: predicate URI alternatives (OR-union in SPARQL).
    - ``kind``: resolver kind passed to ``client.resolve`` when
      the user supplies free text instead of a URI.
    - ``roles``: which node roles the attribute applies to ("entity"/"data").
    - ``via_subclass``: the value is a class matched through the object's
      ``rdf:type``/``rdfs:subClassOf*`` (compiled with the anchored
      sub-SELECT fence; see ``Query.to_sparql``).
    - ``literal``: the value is a plain literal (never resolved to a URI).
    """

    name: str
    predicates: tuple[str, ...]
    kind: str
    roles: frozenset[str]
    via_subclass: bool = False
    literal: bool = False
    doc: str = ""  # one-liner for generated docstrings / facet displays
    # The datatypes the graph holds for a user attribute: XSD IRIs,
    # ``"iri"`` for node values, ``xsd:string`` for plain strings. Empty for
    # built-ins (not discovered). ``Query.schema()`` types columns from it.
    datatypes: frozenset = frozenset()


REGISTRY: dict[str, Attr] = {
    a.name: a
    for a in (
        # rdf:type of the node itself, subclass-closed.
        Attr("type", (str(RDF.type),), "class", BOTH, via_subclass=True,
             doc='class of the node, subclass-closed ("tank" matches all tank kinds)'),
        # watr:hasProcess object, resolved within the process taxonomy (its
        # own extraction kind, so equipment classes never outrank processes).
        Attr("process", (str(WATR.hasProcess),), "process", ENTITY, via_subclass=True,
             doc='treatment process the entity performs ("ozonation", "reverse osmosis")'),
        # Class of a connection point hanging off the entity
        # (s223:hasConnectionPoint -> ?cp a <class>).
        Attr("cp_type", (str(CONNECTION_POINT),), "class", ENTITY, via_subclass=True,
             doc='class of one of the entity\'s connection points ("outlet connection point")'),
        # Properties carry s223:ofMedium; connection points carry
        # s223:hasMedium. One attribute, OR-union of both predicates.
        Attr("medium", (str(OF_MEDIUM), str(HAS_MEDIUM)), "class", BOTH,
             doc='carried medium: ofMedium|hasMedium ("fluid water", "air", "brine")'),
        Attr("substance", (str(OF_SUBSTANCE),), "substance", DATA,
             doc='measured substance/constituent ("chlorine", "organics", "ammonia")'),
        Attr("quantity_kind", (str(HAS_QUANTITY_KIND),), "quantity_kind", DATA,
             doc='QUDT quantity kind ("volume flow rate", "turbidity", "acidity")'),
        Attr("unit", (str(HAS_UNIT),), "unit", DATA,
             doc='QUDT unit ("mg/l", "PSI", "NTU")'),
        Attr("enumeration_kind", (str(HAS_ENUMERATION_KIND),), "class", DATA,
             doc='enumeration kind of a state/enum property ("on off", "run status")'),
        # Origin tag literal on a data node (e.g. "Lab", "SCADA").
        Attr("data_source", (str(DATA_SOURCE),), "any", DATA, literal=True,
             doc='origin tag literal, matched verbatim ("Lab", "SCADA")'),
        # Name of the transform that derived this measurement, recorded by the
        # transform compiler. Absent on measurements that came from a driver.
        Attr("transform", (str(PRODUCED_BY),), "any", DATA, literal=True,
             doc='transform that derived the measurement ("normalize-temperatures")'),
        # The output port of that transform, recorded with it.
        Attr("port", (str(OUTPUT_PORT),), "any", DATA, literal=True,
             doc='output port of the transform that derived the measurement ("max")'),
        # true on the property generated for a stream that was registered
        # without a property_uri; gone once the stream is connected.
        Attr("is_disconnected", (str(IS_DISCONNECTED),), "any", DATA, literal=True,
             doc='true for a stream not connected to a plant property yet'),
        # rdfs:label literal on a data node (stream label / CSV column name).
        Attr("label", (str(RDFS.label),), "any", BOTH, literal=True,
             doc='stream or entity label, matched verbatim ("Influent flow")'),
        # The node's name: an id saved with insert_metadata (a literal, kept
        # as written), else the node's URI. The compiler COALESCEs the two,
        # so where(id=...) takes a saved id, a URI or a CURIE alike.
        Attr("id", (str(ACQUIRIUM_ATTR_NS) + "id",), "any", BOTH, literal=True,
             doc='saved id if any, else the node\'s URI ("pump-7", "urn:plant#p1", "plant:p1")'),
    )
}

# Attributes include("all") leaves out, per node role. type and cp_type
# project one row per asserted type / connection point; a measurement's
# label is already a metadata() column; id repeats the node column unless
# saved, and metadata_objects() carries it regardless.
NOT_IN_ALL = {
    "entity": frozenset({"type", "cp_type", "id", "is_disconnected"}),
    "data": frozenset({"type", "transform", "port", "label", "id", "is_disconnected"}),
}


ATTR_NS = str(ACQUIRIUM_ATTR_NS)

RAW_SUFFIX = "raw"

# Text resolver threshold for attribute values, classes and via predicates,
# on reads (where/entity) and writes (insert_metadata) alike.
RESOLVE_MIN_SCORE = 0.4


def raw_predicate(key: str) -> str:
    """Where the free text a built-in value was resolved from is kept:
    ``attr:unit.raw`` next to ``qudt:hasUnit``. ``include("unit.raw")``
    reads it back like any user attribute."""
    return f"{ATTR_NS}{key}.{RAW_SUFFIX}"


# One segment of a user attribute path: a key of the value map, or a list
# index. Keys are identifier-like so the predicate stays a readable IRI and
# the dot stays the separator; an all-digit segment is a list index.
KEY_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")

# A whole string that is one absolute URI: a scheme with "://", or "urn:",
# and none of the characters an IRI cannot hold. Text that merely mentions a
# link ("see https://...") is not one.
_URI_PATTERN = re.compile(r'^(?:[A-Za-z][A-Za-z0-9+.-]*://|urn:)[^\s<>"{}|\\^`]+$')


def looks_like_uri(value: object) -> bool:
    """True for a string that is a single well-formed absolute URI."""
    return isinstance(value, str) and bool(_URI_PATTERN.match(value))


def check_key(key: object) -> str:
    """Validate one metadata key; returns it. Raises ``ValueError`` otherwise."""
    if not isinstance(key, str) or not KEY_PATTERN.match(key):
        raise ValueError(
            f"invalid metadata key {key!r}: letters, digits, underscore and hyphen, "
            "starting with a letter or underscore"
        )
    return key


def valid_path(path: str) -> bool:
    """A dotted path whose segments are all valid keys or list indices."""
    return bool(path) and all(
        seg.isdigit() or KEY_PATTERN.match(seg) for seg in path.split(".")
    )


def has_index(path: str) -> bool:
    """A dotted path with a list-index segment (``tags.0``, ``items.1.n``)."""
    return any(seg.isdigit() for seg in path.split("."))

# Data graphs only: the ``attr:`` namespace never appears in an ontology, and
# the union with dependencies is orders of magnitude larger to scan.
# Every attr: predicate in use, with the datatype of each value kind it holds
# (DATATYPE errors on an IRI, so COALESCE falls through to the "iri" marker).
DISCOVERY_SPARQL = (
    "SELECT DISTINCT ?p ?dt\nWHERE {\n { ?s ?p ?o .\n"
    f'  FILTER(STRSTARTS(STR(?p), "{ATTR_NS}"))\n'
    '  BIND(COALESCE(STR(DATATYPE(?o)), IF(isIRI(?o), "iri", "")) AS ?dt) }\n'
    ' UNION { ?s ?document ?value .\n'
    ' FILTER(STRSTARTS(STR(?document), "urn:acquirium:metadata:document:"))\n'
    ' BIND(STRAFTER(STR(?document), "urn:acquirium:metadata:document:") AS ?key)\n'
    ' FILTER(REGEX(?key, "^[A-Za-z_][A-Za-z0-9_-]*$"))\n'
    f' FILTER NOT EXISTS {{ ?owner ?projected ?leaf . FILTER(STR(?projected) = CONCAT("{ATTR_NS}", ?key) || STRSTARTS(STR(?projected), CONCAT("{ATTR_NS}", ?key, "."))) }}\n'
    f' BIND(IRI(CONCAT("{ATTR_NS}", ?key)) AS ?p) BIND("" AS ?dt) }}\n}}'
)

# (server_key, graph_version) -> {name: Attr}; one entry per server, since
# every write bumps the version and an older one is never asked for again
_DISCOVERED_CACHE: Dict[tuple, Dict[str, Attr]] = {}


def clear_registry_cache() -> None:
    _DISCOVERED_CACHE.clear()


def _server_key(client) -> str:
    return str(getattr(client, "base_url", id(client)))


def _collapse_indices(path: str) -> Optional[str]:
    """``a.0.b`` -> ``a.b``; ``None`` when the path has no index segment."""
    parts = path.split(".")
    kept = [seg for seg in parts if not seg.isdigit()]
    return ".".join(kept) if len(kept) != len(parts) and kept else None


def _index_key(predicate: str) -> tuple:
    """Sort key placing ``tags.2`` after ``tags.10`` numerically, not lexically."""
    return tuple(
        (0, int(seg)) if seg.isdigit() else (1, seg)
        for seg in predicate[len(ATTR_NS):].split(".")
    )


def list_index(predicate: str) -> tuple:
    """The list position(s) a leaf predicate encodes: ``attr:tags.3`` is
    ``(3,)``, ``attr:items.1.n`` is ``(1,)``, a scalar ``attr:tags`` is
    ``(-1,)`` so it sorts first when a key is a list on one node and a
    scalar on another."""
    digits = tuple(int(seg) for seg in str(predicate)[len(ATTR_NS):].split(".") if seg.isdigit())
    return digits or (-1,)


def is_list_attr(attr: Attr) -> bool:
    """A collapsed list attribute: its name has no index segment but one of
    its predicates does (``tags`` over ``tags.0``, ``tags.1``). ``metadata()``
    returns it as one ``pl.List`` cell per node instead of one row per
    element. A built-in with several values (``medium``) is not a list."""
    if has_index(attr.name):
        return False
    return any(str(p).startswith(ATTR_NS) and has_index(str(p)[len(ATTR_NS):]) for p in attr.predicates)


def user_attributes(predicates: "list[str] | tuple[str, ...]",
                    datatypes: "list[str | None] | None" = None) -> Dict[str, Attr]:
    """Build the discovered-attribute map from the ``attr:`` predicates in use.

    Every predicate yields its exact leaf path; paths with list indices also
    yield the collapsed name, whose predicates are all indices found.
    ``datatypes``, one per predicate (the same predicate may appear with
    several), is collected per attribute; a collapsed list attribute holds
    the union over its elements.
    """
    groups: Dict[str, list] = {}
    types: Dict[str, set] = {}
    for i, pred in enumerate(predicates):
        pred = str(pred)
        if not pred.startswith(ATTR_NS):
            continue
        path = pred[len(ATTR_NS):]
        if not valid_path(path):
            continue
        dt = datatypes[i] if datatypes is not None and i < len(datatypes) else None
        for name in (path, _collapse_indices(path)):
            if name is None:
                continue
            groups.setdefault(name, []).append(pred)
            if dt:
                types.setdefault(name, set()).add(str(dt))
    return {
        name: Attr(name, tuple(sorted(set(preds), key=_index_key)), "any", BOTH,
                   literal=True, doc="user attribute",
                   datatypes=frozenset(types.get(name, ())))
        for name, preds in groups.items()
        if name not in REGISTRY
    }


class Registry(Mapping):
    """Built-in attributes plus those discovered from the connected server.

    Built-ins answer without a server round trip; anything else triggers one
    discovery query, cached per ``(server, graph_version)`` until the graph
    changes. With no client only the built-ins exist.
    """

    def __init__(self, client=None):
        self.client = client
        # One version check per Registry instance: a Query holds one
        # instance, so a metadata()/schema() pass with many lookups costs
        # one GET /graph_version, not one per attribute.
        self._found: Optional[Dict[str, Attr]] = None

    def _discovered(self) -> Dict[str, Attr]:
        """Load user attributes once and share discovery results at the same graph version."""
        if self.client is None:
            return {}
        if self._found is not None:
            return self._found
        key = (_server_key(self.client), self.client.graph_version())
        found = _DISCOVERED_CACHE.get(key)
        if found is None:
            res = self.client.sparql_query(
                DISCOVERY_SPARQL, include_dependencies=False, wait_for_fresh=True,
            )
            cols = res.get("columns", [])
            pi = cols.index("p") if "p" in cols else 0
            di = cols.index("dt") if "dt" in cols else None
            rows = [r for r in res.get("rows", []) if r and r[pi] is not None]
            found = user_attributes(
                [str(r[pi]) for r in rows],
                [r[di] if di is not None and di < len(r) else None for r in rows],
            )
            # Existing registries hold their own references to older results.
            for stale in [k for k in _DISCOVERED_CACHE if k[0] == key[0]]:
                del _DISCOVERED_CACHE[stale]
            _DISCOVERED_CACHE[key] = found
        self._found = found
        return found

    def __getitem__(self, name: str) -> Attr:
        attr = REGISTRY.get(name)
        if attr is not None:
            return attr
        return self._discovered()[name]

    def __contains__(self, name: object) -> bool:
        return name in REGISTRY or name in self._discovered()

    def __iter__(self) -> Iterator[str]:
        yield from REGISTRY
        yield from self._discovered()

    def __len__(self) -> int:
        return len(REGISTRY) + len(self._discovered())

    def children(self, prefix: str) -> "list[Attr]":
        """The leaf attributes under ``prefix.``, list leaves collapsed.

        ``children("product_info")`` is ``[product_info.manufacturer,
        product_info.year]``, sorted by name so a struct's fields have a
        stable order; ``children("calibration")`` includes a nested
        ``calibration.limits.max``. Per-index leaves (``items.0.n``) are left
        out in favour of the collapsed ``items.n``.
        """
        head = prefix + "."
        return sorted(
            (a for a in self.values()
             if a.name.startswith(head) and not has_index(a.name)),
            key=lambda a: a.name,
        )

    def is_group(self, name: str) -> bool:
        """``name`` is a parent key: some attribute lives under ``name.``.

        A group is what ``include("product_info")`` returns as one struct
        cell. A name can be a group and an attribute at once when one node
        holds a scalar under the key and another a dict; ``include`` refuses
        that mixture unless told how to read it. A built-in is never a group:
        ``unit.raw`` (the text a unit was resolved from) is a leaf of its
        own, and ``include("unit")`` stays the unit.
        """
        if name in REGISTRY:
            return False
        return bool(self.children(name))

    def for_role(self, role: str, *, summary: bool = False) -> "list[Attr]":
        """Attributes applicable to ``role``.

        ``summary=True`` leaves out the per-index leaves of a list
        (``tags.0``, ``tags.1``) and keeps the collapsed name (``tags``), so
        ``include("all")`` and ``facets()`` show a list once.
        """
        out = [a for a in self.values() if role in a.roles]
        if summary:
            out = [a for a in out if not has_index(a.name)]
        return out


def normalize_value(v: Any) -> tuple[list[Any], bool]:
    """Normalize a user-supplied attribute value for the compiler.

    Unwraps a :class:`Not` marker, coerces scalars to single-element lists,
    and drops ``None`` entries. Returns ``(values, negated)``.
    """
    negated = isinstance(v, Not)
    if negated:
        v = v.value
    if isinstance(v, (list, tuple, set, frozenset)):
        values = [x for x in v if x is not None]
    else:
        values = [v] if v is not None else []
    return values, negated


def attributes_doc(indent: int = 8) -> str:
    """The registry rendered as a docstring block (single source of truth)."""
    pad = " " * indent
    role = {frozenset({"entity"}): "entity", frozenset({"data"}): "measurement",
            BOTH: "both"}
    width = max(len(n) for n in REGISTRY) + 2
    lines = [f"{pad}Attributes (usable on):"]
    for a in REGISTRY.values():
        lines.append(f"{pad}  {a.name:<{width}}{role[a.roles]:<12}{a.doc}")
    return "\n".join(lines)

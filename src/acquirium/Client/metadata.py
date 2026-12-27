"""Turn an ``insert_metadata`` value map into triples and one SPARQL update.

A value map is ``{key: value}`` on one node. Keys fall into three kinds:

- a built-in attribute of the explore registry (``unit``, ``medium``,
  ``label``, ``type``, ...): written with that attribute's own predicate,
  text resolved to a URI first;
- anything else: a user attribute, ``urn:acquirium:attr#<leaf path>``, one
  predicate per leaf of the (possibly nested) value.

A relation name (``entity``, ``measurement``, ``upstream``, ``downstream``)
is refused: edges of the plant model are not written here.

Nested dicts and lists flatten to dotted leaf paths, ``product_info.year``,
``tags.0``; order and duplicates of a list survive as indices. Scalars are
typed literals. A string that is a URI under a namespace the server knows
(a prefix the loaded graphs and ontologies bind) is written as a URI; any
other string is text, a link to a web page included. A ``URIRef`` is always
a URI.
``None`` on a top-level key removes it.

The update replaces every touched key: delete what the node carries under
the key (the leaf itself and everything under ``key.``), then insert the
new leaves. Keys not mentioned stay. The update is scoped to the graph it
runs in, the reserved metadata source graph, so it never retracts a triple
from the plant model or a driver's graph.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from rdflib import Literal, URIRef
from acquirium.Metadata import document_predicate, document_triples, projected_values

from acquirium.Client.explore.attributes import (
    ATTR_NS,
    REGISTRY,
    Attr,
    check_key,
    looks_like_uri,
    raw_predicate,
)
from acquirium.Client.explore.relations import RELATIONS
from acquirium.internals.internals_namespaces import (
    HAS_MEDIUM,
    OF_MEDIUM,
)

# Built-ins whose write predicate depends on the node: s223 gives a
# Property ``ofMedium`` and a connection or connection point ``hasMedium``.
WRITE_PREDICATES: Dict[str, Dict[str, str]] = {
    "medium": {"data": str(OF_MEDIUM), "entity": str(HAS_MEDIUM)},
}
# Built-ins with no single triple to write: ``cp_type`` is the class of a
# connection point hanging off the entity, which would need a new node.
NOT_WRITABLE = frozenset({"cp_type"})


def metadata_result(result: dict, *earlier: dict) -> dict:
    """Keep refresh failures from every graph edit in one metadata call."""
    key = "transform_reconciliation_error"
    errors = [step[key] for step in (*earlier, result) if step.get(key)]
    return {**result, key: "\n".join(dict.fromkeys(errors))} if errors else result


def is_uri(value: Any) -> bool:
    return isinstance(value, URIRef) or looks_like_uri(value)


def in_namespace(value: str, namespaces: Iterable[str]) -> bool:
    """True when ``value`` starts with one of ``namespaces`` and names
    something after it."""
    return any(value.startswith(ns) and len(value) > len(ns) for ns in namespaces)


def to_term(value: Any, namespaces: Iterable[str] = ()) -> "Literal | URIRef":
    """The RDF term for one scalar: a typed literal, or a URI.

    A ``URIRef`` is a URI. A string is a URI when it is one and falls under
    one of ``namespaces``; otherwise it is text. The query compiler matches
    a URI-looking string in both forms, so a filter finds what was written
    either way.
    """
    if isinstance(value, URIRef):
        return value
    if isinstance(value, (int, float, datetime, date)):  # bool is an int
        return Literal(value)
    if isinstance(value, str):
        return (URIRef(value) if looks_like_uri(value) and in_namespace(value, namespaces)
                else Literal(value))
    raise TypeError(
        f"unsupported metadata value {value!r}: use str, int, float, bool, date, "
        "datetime, a URI, or a dict/list of those"
    )


def flatten(values: Mapping[str, Any]) -> Tuple[Dict[str, Any], List[str]]:
    """``{key: value}`` -> ``({leaf path: scalar}, [keys to remove])``.

    Keys are validated with :func:`~explore.attributes.check_key`; list
    indices are 0-based. A ``None``, an empty dict or an empty list at top
    level removes an ordinary key. Nested nulls and empty containers have
    no scalar projection; their exact shape lives in the shared document.
    The explicit metadata namespace allows arbitrary nested JSON keys.
    """
    leaves: Dict[str, Any] = {}
    removed: List[str] = []

    def walk(prefix: str, value: Any) -> None:
        if value is None:
            return
        if isinstance(value, Mapping):
            for k, v in value.items():
                walk(f"{prefix}.{check_key(k)}", v)
        elif isinstance(value, (list, tuple)):
            for i, v in enumerate(value):
                walk(f"{prefix}.{i}", v)
        else:
            leaves[prefix] = value

    for key, value in values.items():
        check_key(key)
        if value is None or (isinstance(value, (Mapping, list, tuple)) and len(value) == 0):
            removed.append(key)
            continue
        walk(key, projected_values(value) if key == "metadata" else value)
    return leaves, removed


@dataclass
class Write:
    """The triples and replacements one node's value map produces."""

    subject: URIRef
    # predicates replaced on the subject (built-ins)
    replace_forward: List[str] = field(default_factory=list)
    # user attribute keys replaced (leaf and everything under ``key.``)
    replace_keys: List[str] = field(default_factory=list)
    triples: List[tuple] = field(default_factory=list)

    @property
    def signature(self) -> tuple:
        return (tuple(self.replace_forward), tuple(self.replace_keys))


def _builtin_predicate(attr: Attr, role: str) -> str:
    by_role = WRITE_PREDICATES.get(attr.name)
    if by_role is not None:
        return by_role[role]
    return attr.predicates[0]


def resolve_values(key, value, resolve, *, strict=True, raw_value=...):
    """Return shape-preserving terms and raw spellings, or omit an unresolved field.

    ``value`` may contain saved canonical terms; ``raw_value`` retains the user's
    spelling without resolving it again. Null positions survive in saved terms.
    """
    attr = REGISTRY[key]
    items = value if isinstance(value, (list, tuple)) else [value]
    terms = []
    for item in items:
        if isinstance(item, (Mapping, list, tuple)):
            raise ValueError(f"attribute {key!r} takes scalar values, got {item!r}")
        term = item
        if item is not None and not attr.literal:
            term = str(item) if is_uri(item) else resolve(str(item), attr.kind)
            if term is None:
                if not strict:
                    return None
                raise ValueError(f"Could not resolve {item!r} as {attr.kind} for attribute {key!r}")
            term = str(term)
        terms.append(term)
    raw_value = value if raw_value is ... else raw_value
    raw = raw_value if isinstance(raw_value, (list, tuple)) else [raw_value]
    raw = [str(item) for item in raw if item is not None and not is_uri(item)] if not attr.literal else []
    return (terms if isinstance(value, (list, tuple)) else terms[0]), raw


def plan_write(
    subject: str,
    values: Mapping[str, Any],
    *,
    role: str,
    resolve: Callable[[str, str], Optional[str]],
    resolved: Mapping[str, Any] | None = None,
    strict: bool = True,
    namespaces: Iterable[str] = (),
) -> Write:
    """Build the :class:`Write` for one node.

    ``role`` is ``"data"`` or ``"entity"`` (which predicate a built-in
    takes, and whether it applies). ``resolve(text, kind)`` turns text on a
    URI-valued built-in into a URI, or ``None``. Saved ``resolved`` terms
    bypass resolution; non-strict projection omits unresolved whole fields.
    ``namespaces`` are the namespace URIs a URI-looking user attribute value
    must fall under to be written as a URI.
    """
    namespaces = tuple(namespaces)
    w = Write(subject=URIRef(subject))
    leaves, removed = flatten(values)
    # The ordinary patch API still removes top-level null/empty values.
    # A namespaced metadata document is an explicit value, including empties.
    documents = {key: value for key, value in values.items()
                 if key == "metadata" or value is not None and value != {} and value != []}

    for key, value in values.items():
        attr = REGISTRY.get(key)
        if attr is None and (key in RELATIONS or key == "measurement"):
            raise ValueError(
                f"{key!r} names a relation of the plant model; insert_metadata writes "
                "attributes only")
        if attr is not None:
            if key in NOT_WRITABLE:
                raise ValueError(f"attribute {key!r} cannot be written: it describes another node")
            if role not in attr.roles:
                raise ValueError(f"attribute {key!r} does not apply to a {role} node")
            pred = _builtin_predicate(attr, role)
            w.replace_forward.append(pred)
            if not attr.literal:
                # also replaces the text a previous value was resolved from
                # (attr:<key>.raw), even when the new value is a URI
                w.replace_keys.append(key)
            if value is None and key not in (resolved or {}):
                continue
            result = resolve_values(key, (resolved or {}).get(key, value), resolve,
                                    strict=strict, raw_value=value)
            if result is None:
                continue
            terms, raw = result
            for text in raw:
                w.triples.append((w.subject, URIRef(raw_predicate(key)), Literal(text)))
            for v in terms if isinstance(terms, (list, tuple)) else [terms]:
                if v is None:
                    continue
                if attr.literal:
                    term = Literal(v) if not isinstance(v, URIRef) else v
                else:
                    term = URIRef(v)
                w.triples.append((w.subject, URIRef(pred), term))
        else:
            w.replace_keys.append(key)
    for path, scalar in leaves.items():
        if path.split(".", 1)[0] in REGISTRY:
            continue
        w.triples.append((w.subject, URIRef(ATTR_NS + path), to_term(scalar, namespaces)))
    w.triples.extend(document_triples(subject, documents))
    w.replace_forward.extend(str(document_predicate(key)) for key in values)
    return w


def update_text(writes: Iterable[Write]) -> str:
    """One SPARQL update for the writes: the deletes, then one INSERT DATA.

    Each node with replaced keys gets its own DELETE naming the subject, so
    the store looks the node up by index; a VALUES list joined against
    ``?s ?p ?o`` scans the whole graph instead. Meant to run inside the
    metadata graph (the store scopes an update to its graph), so no GRAPH
    clause.
    """
    ops: List[str] = []
    for w in writes:
        forward, keys = w.signature
        if forward or keys:
            terms = [f"?p = <{p}>" for p in forward]
            terms += [f"?p = <{ATTR_NS}{k}>" for k in keys]
            # Replacing a parent key clears its flattened descendants too.
            # The dot keeps deletion scoped to the key's path.
            terms += [f'STRSTARTS(STR(?p), "{ATTR_NS}{k}.")' for k in keys]
            subject = w.subject.n3()
            ops.append(
                f"DELETE {{ {subject} ?p ?o }}\nWHERE {{\n  {subject} ?p ?o .\n"
                f"  FILTER({' || '.join(terms)})\n}}"
            )
    triples = [t for w in writes for t in w.triples]
    if triples:
        body = "\n".join(f"  {s.n3()} {p.n3()} {o.n3()} ." for s, p, o in triples)
        ops.append(f"INSERT DATA {{\n{body}\n}}")
    return " ;\n".join(ops)

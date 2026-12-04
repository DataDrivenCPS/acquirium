"""Core immutable query builder for the explore layer.

``Query`` is the query builder: short verbs
(``entity`` / ``related`` / ``measurement`` / ``where`` / ``include`` /
``alias`` / ``drop`` / ``refocus``) build an immutable :class:`QueryGraph`, and terminals
(``metadata`` / ``data`` / ``dataframe`` / ``execute`` / ``to_sparql``) run
it. Compilation is delegated to the pure
:func:`~acquirium.Client.explore.compile.compile_sparql`.

Every verb returns a **new** ``Query`` with a fresh result cache, so variants can
be kept side by side::

    ro = aq.query().entity("reverse osmosis membrane").alias("ro")
    out = ro.related("outlet connection point", alias="out")
    permeate = out.measurement(alias="permeate")
    permeate.metadata()
    permeate.data(start=t0, end=t1)["permeate"]
"""
from __future__ import annotations

from dataclasses import dataclass, field, fields, is_dataclass, replace
from datetime import datetime, timezone
import json
from typing import Any, Callable, Dict, List, Optional, TYPE_CHECKING

import polars as pl
from rdflib import URIRef

from acquirium.Client.explore.attributes import (
    ATTR_NS, NOT_IN_ALL, RESOLVE_MIN_SCORE, Not, Registry, attributes_doc, is_list_attr, list_index,
    normalize_value,
)
from acquirium.Client.explore.compile import attr_var, compile_parts, compile_sparql
from acquirium.Client.explore.expr import ORDERING, BoolOp, Compare, Expr
from acquirium.Client.explore.expr import attr_name as _path_name
from acquirium.Client.explore.relations import RELATIONS
from acquirium.Client.explore.typed import (
    CAST_DTYPES, IRI, cast_values, coerce, column_dtype, dtype_for_datatypes, normalize_type, parse_cell,
    result_datatypes,
)
from acquirium.Client.query_graph import DataNodeInfo, QueryEdge, QueryGraph, QueryNode
from acquirium.internals.atomic_file import canonical_json
from acquirium.internals.internals_namespaces import OUTPUT_SCOPE, S223
from acquirium.internals._names import accepts_old_names, warn_deprecated

if TYPE_CHECKING:
    from acquirium.Client.client import AcquiriumClient
    from acquirium.Client.data_object import DataObject
    from acquirium.Client.explore.facets import FacetSummary

_DIRECTIONS = ("upstream", "downstream")
# "all" names every attribute in include(), so it cannot name a node
_RESERVED_ALIASES = frozenset({"all"})


def _is_uri(text: Any) -> bool:
    return isinstance(text, str) and (
        text.startswith("urn:") or text.startswith("http://") or text.startswith("https://")
    )


# Text such as ``entity("pump")`` resolves through a client, which a query
# declared in a transform file (``aq.Query()``) does not have: the server
# imports that file to install it, and every calculation worker imports it
# again. Without a client, each such text becomes an ``Unresolved`` value
# that carries the request to resolve it. The query graph keeps its shape, so
# a declaration can check its nodes and aliases, and ``Query.bind`` swaps the
# values for a client's answers before the query is compiled for use.
@dataclass(frozen=True)
class Unresolved:
    """Text a query built without a client names, kept until ``Query.bind``.

    ``request`` is what resolving it takes (see ``Query._answer``), held as
    canonical JSON so the value stays hashable. ``inverted`` marks a
    predicate walked backwards, which reads ``"^"`` once resolved.
    """

    request: str
    inverted: bool = False

    @property
    def text(self) -> str:
        """The text as the query named it."""
        request = json.loads(self.request)
        return request.get("text") or request.get("curie") or request["record"][request["key"]][0]


def _unresolved(**request: Any) -> Unresolved:
    return Unresolved(canonical_json(request))


def _invert(term: "str | Unresolved") -> "str | Unresolved":
    """``term`` walked backwards: a ``"^"`` predicate, or one once it resolves."""
    return replace(term, inverted=True) if isinstance(term, Unresolved) else f"^{term}"


def _map_unresolved(value: Any, swap: Callable[[Unresolved], Any]) -> Any:
    """``value`` with ``swap`` applied to every ``Unresolved`` in it.

    Walks the query graph's frozen dataclasses, dicts, lists and tuples, where
    one may sit in a node constraint, an attribute filter, an expression, or
    an edge's predicates.
    """
    if isinstance(value, Unresolved):
        return swap(value)
    if is_dataclass(value) and not isinstance(value, type):
        return replace(value, **{f.name: _map_unresolved(getattr(value, f.name), swap)
                                 for f in fields(value) if f.init})
    if isinstance(value, dict):
        return {key: _map_unresolved(item, swap) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return type(value)(_map_unresolved(item, swap) for item in value)
    return value


def _iso(v: "datetime | str | None") -> "str | None":
    return v.isoformat() if isinstance(v, datetime) else v


@accepts_old_names
@dataclass(frozen=True)
class Query:
    """Immutable explore query, bound to an Acquirium client when it runs.

    A transform declaration can build one with ``aq.Query()``. The server
    supplies the client when it resolves the query.
    """

    client: "AcquiriumClient | None" = None
    query_graph: QueryGraph = field(default_factory=QueryGraph)
    cache: Dict[str, Any] = field(default_factory=dict, compare=False)
    # The replacement view set with ``view()``; reads and transform inputs use it.
    selected_view: Optional[str] = None

    # ---------- internal helpers ----------

    @property
    def registry(self) -> Registry:
        """Attributes this query can name: built-ins plus those discovered
        from the connected server (see ``explore.attributes.Registry``).

        One instance per ``Query``, kept in its cache: every verb returns a
        new ``Query`` and so re-checks the graph version once, while the
        many lookups inside one ``metadata()`` or ``schema()`` share it."""
        reg = self.cache.get("_registry")
        if reg is None:
            reg = Registry(self.client)
            self.cache["_registry"] = reg
        return reg

    def _next_id(self) -> int:
        return max(self.query_graph.nodes, default=-1) + 1

    def _with_graph(self, g: QueryGraph) -> "Query":
        return Query(client=self.client, query_graph=g, selected_view=self.selected_view)

    def view(self, name: str) -> "Query":
        """Read the matched measurements through ``"canonical"``, ``"raw"``
        or ``"exact"``.

        ``"canonical"``, the default, reads each measurement's last
        replacement stage, even one the query names by transform, stream or
        point; ``"raw"`` reads its original samples; ``"exact"`` reads the
        stage the query matched, such as an intermediate transform's own output.
        A transform input built from this query binds the same stage.
        """
        from acquirium.replacements import QUERY_VIEWS
        if name not in QUERY_VIEWS:
            raise ValueError("view must be 'canonical', 'raw' or 'exact'")
        return Query(client=self.client, query_graph=self.query_graph, selected_view=name)

    def _as_uri(self, value: str | URIRef, kind: str) -> str:
        """Coerce a class/predicate input to a URI: passthrough or text-resolve."""
        if isinstance(value, URIRef) or _is_uri(value):
            return str(value)
        return self._resolve_one(str(value), kind, f"Could not resolve {value!r} as {kind}")

    def _resolve_one(self, text: str, kind: str, error: str) -> str:
        """Resolve one text of ``kind``, raising ``error`` when nothing matches.

        Without a client the text is kept ``Unresolved``, and ``error`` is
        raised by ``bind`` instead.
        """
        if self.client is None:
            return _unresolved(text=text, kind=kind, error=error)
        uri = self.client.resolve(text, kind, min_score=RESOLVE_MIN_SCORE)
        if uri is None:
            raise ValueError(error)
        return uri

    def _normalize_instance_uri(self, uri: str | URIRef | None, *, param: str = "uri") -> str | None:
        """Accept an explicit node URI or expand a CURIE using the client namespaces."""
        if uri is None:
            return None
        if isinstance(uri, URIRef) or _is_uri(uri):
            return str(uri)
        if isinstance(uri, str):
            error = f"Invalid URI or CURIE '{uri}' for parameter '{param}'"
            if self.client is None:
                return _unresolved(curie=uri, error=error)
            try:
                return self.client.expand_uri(uri)
            except Exception as e:
                raise ValueError(f"{error}: {e}")
        raise ValueError(
            f"{param} must be a URI (urn:..., http://..., https://...) "
            f"or a CURIE 'prefix:local' with a bound prefix"
        )

    def _source_id(self, frm: Optional[str], *, verb: str) -> int:
        src_id = self.query_graph.resolve_alias(frm)
        if src_id is None:
            raise ValueError(f"{verb}: no source node (set frm or start with entity())")
        return src_id

    def _src_alias(self, src_id: int) -> str:
        return self.query_graph.aliases_reverse.get(src_id, str(src_id))

    def _require_free_alias(self, g: QueryGraph, alias: str, *, verb: str) -> str:
        """Reject a user-supplied alias already naming another node.

        Derived aliases (class-name defaults, ``{src}_data``) are silently
        uniquified instead — see ``_unique_alias``."""
        if alias in _RESERVED_ALIASES:
            raise ValueError(f"{verb}: alias {alias!r} is reserved; pick a different name")
        if alias in g.aliases:
            raise ValueError(
                f"{verb}: alias {alias!r} is already used by another node; "
                f"pick a different name (or omit alias= for an auto-unique default)"
            )
        return alias

    def _unique_alias(self, g: QueryGraph, base: str) -> str:
        if base not in g.aliases and base not in _RESERVED_ALIASES:
            return base
        i = 2
        while f"{base}_{i}" in g.aliases:
            i += 1
        return f"{base}_{i}"

    def _default_alias(self, g: QueryGraph, cls: Any) -> Optional[str]:
        """Default node alias: the class text as given, or a class URI's
        local name; None -> numeric fallback.

        It never depends on the client, so a query declared with
        ``aq.Query()`` in a transform file names its columns as the same query
        built with a client does.
        """
        if cls is None:
            return None
        s = str(cls)
        if isinstance(cls, URIRef) or _is_uri(s):
            name = s.split("#")[-1].rsplit("/", 1)[-1]
        else:
            name = s
        return self._unique_alias(g, name)

    def _lower_via(self, via: str) -> tuple:
        """Lower a single-predicate ``via`` into a repeatable step program.

        The predicate may be a URI or free text (server-resolved as kind
        "predicate"); a ``"^"`` prefix inverts it. The step repeats up to
        ``max_depth`` times (default 3), so ``via="hasMember"`` walks nested
        membership. Returns ``(program, default_hops)``.
        """
        pred = via.strip()
        inverted = pred.startswith("^")
        core = pred[1:] if inverted else pred
        if not core:
            raise ValueError("related: empty via predicate")
        if not _is_uri(core):
            core = self._resolve_one(core, "predicate", (
                f"related: could not resolve via predicate {core!r} "
                f"(pass 'any', a predicate URI/text, or a list of predicates)"
            ))
        pred_uri = _invert(core) if inverted else core
        program = ((((pred_uri, None),),), True),
        return program, 3

    def _resolve_attr_values(self, attrs: Dict[str, Any]) -> Dict[str, Any]:
        """Validate attr names and resolve text values to URIs in one joint call.

        URIs/URIRefs pass through; literal attrs keep their raw value; the
        remaining text values are resolved together via
        ``client.resolve`` so siblings disambiguate each other.
        ``Not`` markers are preserved around the resolved value.
        """
        registry = self.registry
        unknown = [k for k in attrs if k not in registry]
        groups = [k for k in unknown if registry.is_group(k)]
        if groups:
            raise ValueError(
                f"{groups[0]!r} is a group of keys; filter one of its leaves: "
                f"{[a.name for a in registry.children(groups[0])]}")
        if unknown:
            raise ValueError(f"unknown attribute(s) {unknown}; known: {sorted(registry)}")

        resolved = self._resolve_texts({
            f"{name}_{i}": (registry[name], v)
            for name, raw in attrs.items()
            for i, v in enumerate(normalize_value(raw)[0])
        })

        out: Dict[str, Any] = {}
        for name, raw in attrs.items():
            values, negated = normalize_value(raw)
            if not values:
                continue
            coerced: List[Any] = []
            for i, v in enumerate(values):
                coerced.extend(self._id_alternatives(v) if name == "id" else [resolved[f"{name}_{i}"]])
            value = coerced[0] if len(coerced) == 1 else coerced
            out[name] = Not(value) if negated else value
        return out

    def _resolve_texts(self, items: Dict[str, tuple]) -> Dict[str, Any]:
        """``{key: (attr, value)}`` -> ``{key: value}``, text on a URI-valued
        attribute resolved to a URI in one joint ``client.resolve`` call so
        siblings disambiguate each other. Literal attributes keep their
        value; URIs pass through as strings."""
        record = {k: (str(v), attr.kind) for k, (attr, v) in items.items()
                  if not (attr.literal or isinstance(v, URIRef) or _is_uri(v))}
        offline = self.client is None
        found = {} if offline or not record else self.client.resolve(record, min_score=RESOLVE_MIN_SCORE)
        out: Dict[str, Any] = {}
        for k, (attr, v) in items.items():
            error = f"Could not resolve {v!r} as {attr.kind} for attribute {attr.name!r}"
            if k not in record:
                out[k] = v if attr.literal else str(v)
            elif offline:
                # Each value carries the whole record, so ``bind`` resolves
                # the siblings jointly, as a client would here.
                out[k] = _unresolved(record=record, key=k, error=error)
            elif found.get(k) is None:
                raise ValueError(error)
            else:
                out[k] = found[k]
        return out

    def _id_alternatives(self, value: Any) -> List[Any]:
        """``where(id=value)`` matches a saved id or the node's URI, so a
        CURIE also stands for the URI it expands to; anything else is kept
        as given."""
        if isinstance(value, str) and not _is_uri(value) and ":" in value:
            if self.client is None:
                # Expanded when the query is bound, as a client would here.
                return [value, _unresolved(curie=value, optional=True)]
            try:
                return [value, self.client.expand_uri(value)]
            except Exception:
                return [value]
        return [value]

    def _resolve_expr_values(self, exprs: "tuple[Expr, ...]") -> "tuple[Expr, ...]":
        """Validate the attributes an expression tree names and resolve text.

        Same rules as the kwargs: a text value on a URI-valued built-in
        (``aq.attr.unit == "mg/L"``) is resolved jointly with its siblings;
        literal attributes keep their value. Ordering comparisons apply to
        literal attributes only, and subclass-matched attributes (``type``,
        ``process``, ``cp_type``) only as a bare ``==``, which is the kwarg
        form; inside ``|``/``~`` they would need the class closure in a
        FILTER, which the compiler does not do.
        """
        registry = self.registry

        def expand_groups(e: Expr) -> Expr:
            # exists() on a parent key: the node has some leaf under it
            if isinstance(e, BoolOp):
                return BoolOp(e.op, tuple(expand_groups(o) for o in e.operands))
            if e.attr not in registry and registry.is_group(e.attr):
                children = [a.name for a in registry.children(e.attr)]
                if e.op != "exists":
                    raise ValueError(
                        f"{e.attr!r} is a group of keys; compare one of its leaves: {children}")
                parts = tuple(Compare(c, "exists") for c in children)
                return parts[0] if len(parts) == 1 else BoolOp("or", parts)
            return e

        exprs = tuple(expand_groups(e) for e in exprs)
        leaves: List[Compare] = []

        def walk(e: Expr, nested: bool) -> None:
            if isinstance(e, BoolOp):
                for o in e.operands:
                    walk(o, True)
                return
            if e.attr not in registry:
                raise ValueError(f"unknown attribute {e.attr!r}; known: {sorted(registry)}")
            attr = registry[e.attr]
            if e.op in ORDERING and not attr.literal:
                raise ValueError(
                    f"{e.op!r} applies to literal attributes; {e.attr!r} holds URIs")
            if attr.via_subclass and (nested or e.op != "=="):
                raise ValueError(
                    f"attribute {e.attr!r} matches by class closure and supports only a "
                    f"bare == (use where({e.attr}=...))")
            leaves.append(e)

        for e in exprs:
            walk(e, False)

        # ordering comparisons are on literals (checked above) and exists has
        # no value: only equality and membership carry text to resolve
        resolved = self._resolve_texts({
            f"{i}_{j}": (registry[e.attr], v)
            for i, e in enumerate(leaves) if e.op in ("==", "!=", "in")
            for j, v in enumerate(e.value if e.op == "in" else [e.value])
        })

        def resolve_leaf(i: int, e: Compare) -> Compare:
            if e.attr == "id" and e.op in ("==", "in"):
                values = [a for v in (e.value if e.op == "in" else [e.value])
                          for a in self._id_alternatives(v)]
                return replace(e, op="in", value=tuple(values)) if len(values) > 1 else e
            if registry[e.attr].literal or e.op not in ("==", "!=", "in"):
                return e
            out = [resolved[f"{i}_{j}"] for j in range(len(e.value) if e.op == "in" else 1)]
            return Compare(e.attr, e.op, out if e.op == "in" else out[0])

        counter = iter(range(len(leaves)))

        def rebuild(e: Expr) -> Expr:
            if isinstance(e, BoolOp):
                return BoolOp(e.op, tuple(rebuild(o) for o in e.operands))
            return resolve_leaf(next(counter), e)

        return tuple(rebuild(e) for e in exprs)

    def _node_attrs(self, g: QueryGraph, nid: int) -> list:
        """The attributes ``include("all")`` and ``facets()`` cover for a node:
        every attribute on an entity node, the measurement ones on a
        measurement node; a list attribute once, under its collapsed name."""
        if nid in g.data_nodes:
            return self.registry.for_role("data", summary=True)
        return self.registry.for_role("entity", summary=True) + [
            a for a in self.registry.for_role("data", summary=True) if "entity" not in a.roles]

    def _check_applies(self, g: QueryGraph, nid: int, name: str, verb: str = "") -> None:
        """Refuse an attribute a measurement node cannot carry.

        Only measurement nodes are gated: ``process`` or ``cp_type`` on a
        measurement is a mistake worth an error. An entity node accepts every
        attribute, since a measurement point is an entity too and a class can
        match equipment and points alike; the column is null where a node
        lacks the attribute.
        """
        if nid not in g.data_nodes:
            return
        registry = self.registry
        if name not in registry:      # built-ins answer without asking the server
            return                    # a parent key: its leaves are user attributes
        if "data" not in registry[name].roles:
            alias = g.aliases_reverse.get(nid, str(nid))
            prefix = f"{verb}: " if verb else ""
            raise ValueError(f"{prefix}attribute {name!r} does not apply to data node {alias!r}")

    def _apply_exprs(self, g: QueryGraph, node_ids: List[int], exprs: "tuple[Expr, ...]") -> QueryGraph:
        """Store expressions on the given nodes (role-checked)."""
        ptr = g.current_pointer
        for nid in node_ids:
            is_data = nid in g.data_nodes
            for e in exprs:
                for name in e.attributes():
                    self._check_applies(g, nid, name)
            if is_data:
                info = g.data_nodes[nid]
                g = g.with_data_node(replace(info, exprs=tuple(info.exprs) + exprs))
            else:
                node = g.nodes[nid]
                constraints = dict(node.constraints)
                constraints["exprs"] = tuple(constraints.get("exprs") or ()) + exprs
                g = g.with_node(replace(node, constraints=constraints))
        return replace(g, current_pointer=ptr)

    def _apply_attrs(self, g: QueryGraph, node_ids: List[int], resolved: Dict[str, Any]) -> QueryGraph:
        """Store resolved attribute constraints on the given nodes (role-checked)."""
        ptr = g.current_pointer
        for nid in node_ids:
            is_data = nid in g.data_nodes
            for name in resolved:
                self._check_applies(g, nid, name)
            if is_data:
                info = g.data_nodes[nid]
                filters = dict(info.filters)
                filters.update(resolved)
                g = g.with_data_node(replace(info, filters=filters))
            else:
                node = g.nodes[nid]
                constraints = dict(node.constraints)
                merged = dict(constraints.get("attrs") or {})
                merged.update(resolved)
                constraints["attrs"] = merged
                g = g.with_node(replace(node, constraints=constraints))
        return replace(g, current_pointer=ptr)

    # ---------- verbs ----------

    def entity(self, cls: str | URIRef | None = None, *, uri: str | URIRef | None = None,
               alias: Optional[str] = None, **attrs: Any) -> "Query":
        """Add a new entity node to the pattern and point at it.

        ``cls`` is a class URI or free text (resolved via the server);
        ``uri`` pins a specific instance. Extra keyword arguments are
        attribute filters applied to the new node (same as ``where()``)::

            aq.query().entity("Equipment", process="ozonation")
        """
        instance_uri = self._normalize_instance_uri(uri)
        if cls is None and instance_uri is None and not attrs:
            raise ValueError("entity: provide cls, uri, or attribute filters")
        constraints: Dict[str, Any] = {}
        if cls is not None:
            constraints["rdf_class"] = self._as_uri(cls, "class")
        if instance_uri is not None:
            constraints["instance_uri"] = instance_uri
        if alias is not None:
            self._require_free_alias(self.query_graph, alias, verb="entity")
        else:
            alias = self._default_alias(self.query_graph, cls)
        node = QueryNode(id=self._next_id(), alias=alias, constraints=constraints)
        q2 = self._with_graph(self.query_graph.with_node(node))
        if attrs:
            resolved = q2._resolve_attr_values(attrs)
            q2 = q2._with_graph(q2._apply_attrs(q2.query_graph, [node.id], resolved))
        return q2

    def related(self, cls: str | URIRef | None = None, *, uri: str | URIRef | None = None,
                alias: Optional[str] = None, frm: Optional[str] = None,
                via: Any = "any", direction: Optional[str] = None,
                max_depth: Optional[int] = None, nearest: Optional[bool] = None,
                **attrs: Any) -> "Query":
        """Add an entity related to an existing node and point at it.

        - ``frm``: alias of the source node (default: current pointer).
        - ``via``: ``"any"``/``"all"`` (any predicate except hidden ones,
          see ``hidden.hide``), a single predicate (URI or free text,
          ``"^"`` inverts, repeatable up to ``max_depth``), or a list of
          predicate URIs / free-text names (compiled as SPARQL chains).
        - ``direction``: ``"upstream"``/``"downstream"`` s223 topology
          traversal (``via="any"`` only); the exact step patterns each
          direction infers are documented in ``explore.directions``.
        - ``max_depth``: bound on total steps; ``max_depth=0`` means
          unbounded (explicit opt-in). Defaults: 3 for ``"any"``/single
          predicates/directional, 1 for predicate lists.
        - ``nearest``: keep only the closest match(es) per source instead of
          all reachable ones (equal-distance ties all survive). With
          ``via="any"`` distance means raw RDF hops over all non-hidden
          predicates (graph-nearest). With ``direction=`` the flow is
          searched place by place (the adjacent connection, the next entity,
          the next connection, ...) and the first place holding a match
          wins; class and attribute filters decide what counts as a match.

        Via-expression and ``via="any"`` edges are resolved by client-side
        BFS at execute time (SPARQL cannot evaluate multi-hop any-predicate
        chains); predicate lists and directional traversal compile to SPARQL
        directly.
        """
        instance_uri = self._normalize_instance_uri(uri)
        if cls is None and instance_uri is None and not attrs:
            raise ValueError("related: provide cls, uri, or attribute filters")
        src_id = self._source_id(frm, verb="related")

        if direction is not None and direction not in _DIRECTIONS:
            raise ValueError(f"related: direction must be one of {_DIRECTIONS}, got {direction!r}")

        preds: Optional[List[str]] = None
        patterns: Optional[tuple] = None
        default_hops = 3
        if isinstance(via, (list, tuple)) and via and all(
                isinstance(c, tuple) for c in via):
            # step alternatives in program-IR form, e.g. the exported
            # direction constants: via=UPSTREAM_EQUIPMENT (repeatable)
            patterns = ((tuple(via), True),)
        elif isinstance(via, (list, tuple)):
            preds = [
                _invert(self._as_uri(str(p)[1:], 'predicate')) if str(p).startswith("^")
                else self._as_uri(p, "predicate")
                for p in via
            ]
            default_hops = 1
        elif via in ("any", "all"):
            if direction is None:
                # Wildcard traversal program: any predicate except the hidden
                # set. Multi-hop any-predicate chains are join-explosive in
                # SPARQL, so program edges resolve by client-side BFS at
                # execute time; distance means raw RDF hops. Bounded to 3 by
                # default; pass max_depth=0 for unbounded reachability.
                patterns = (((("*", None),),), True),
        elif isinstance(via, str):
            patterns, default_hops = self._lower_via(via)
        else:
            raise ValueError(
                f"related: via must be 'any'/'all', a predicate, or a list of predicates, got {via!r}"
            )

        if direction is not None and (preds is not None or patterns is not None):
            raise ValueError(
                "related: direction only combines with via='any'; explicit "
                "predicates/steps encode their own direction"
            )

        if nearest is None:
            # default: plain any-relatedness means the *nearest* matches;
            # via expressions / predicate lists / direction default to all
            nearest = via == "any" and direction is None
        if nearest and preds is not None:
            # a predicate list is a one-segment repeatable program
            patterns = ((tuple(((p, None),) for p in preds), True),)
            preds = None
        # nearest with direction: a direction edge executed place by place
        # (connection, entity, connection, ...); see explore.places.

        hops = max_depth if max_depth is not None else default_hops

        constraints: Dict[str, Any] = {}
        if cls is not None:
            constraints["rdf_class"] = self._as_uri(cls, "class")
        if instance_uri is not None:
            constraints["instance_uri"] = instance_uri
        new_id = self._next_id()
        if alias is not None:
            self._require_free_alias(self.query_graph, alias, verb="related")
        else:
            alias = self._default_alias(self.query_graph, cls)
        g = self.query_graph.with_node(QueryNode(id=new_id, alias=alias, constraints=constraints))
        edge = QueryEdge(source_id=src_id, target_id=new_id, hops=hops,
                         predicates=preds, direction=direction, patterns=patterns,
                         nearest=nearest)
        q2 = self._with_graph(g.with_edge(edge, new_pointer=new_id))
        if attrs:
            resolved = q2._resolve_attr_values(attrs)
            q2 = q2._with_graph(q2._apply_attrs(q2.query_graph, [new_id], resolved))
        return q2

    def measurement(self, *, frm: "str | list | tuple | None" = None, alias: Optional[str] = None,
                    direction: Optional[str] = None, max_depth: int = 3,
                    nearest: Optional[bool] = None, include_connection_points: bool = True,
                    uri: str | URIRef | None = None, stream: Any = None, **attrs: Any) -> "Query":
        """Attach a measurement point (data node) to the pattern and point at it.

        Matches nodes carrying an external reference one hop from the source.
        By default that includes measurements on the source's connection
        points (inlet, outlet, bidirectional) as well as on the source
        itself; pass ``include_connection_points=False`` for only the
        source's own measurements. ``frm`` accepts an alias, ``None``
        (current pointer), a list of aliases, or ``"*"`` — one measurement
        node is attached per named entity (``Pump_data``, ``Tank_data``,
        ...). On an **empty query** this is the root
        form — every measurement point in the plant, no entity anchor
        (default alias ``"data"``)::

            aq.query().measurement()                    # all registered streams
            aq.query().measurement(quantity_kind="ph")  # filtered

        With ``direction`` set, the flow is searched in *places*. For
        ``"downstream"`` from A in ``A -pipe-> B -pipe-> C``: A's own outlet
        connection points; the pipe; B together with its inlet and outlet
        connection points; the next pipe; C with its connection points.
        ``"upstream"`` mirrors this from the source's inlet. ``max_depth``
        counts entities (``max_depth=1`` reaches B), ``0`` is unbounded.

        ``nearest`` defaults to ``True`` with a direction: each source keeps
        the points of the first place that holds a match, so with
        ``quantity_kind="pressure"`` the search continues past places without
        a pressure reading, up to ``max_depth``. Ties within a place all
        survive. ``nearest=False`` returns every point within ``max_depth``.
        Without a direction the entity's own points and its connection-point
        points are one place already, so ``nearest`` has no effect. The node
        each point hangs off is exposed as ``<alias>_<direction>_entity``::

            q.measurement(direction="upstream", quantity_kind="ph")
            q.measurement(direction="downstream", nearest=False, max_depth=2)

        ``uri`` pins the measurement node to one point (a full URI or a
        bound CURIE), the way ``entity(uri=...)`` does for an entity::

            aq.query().measurement(uri="wbs:RO-in-pressure")

        ``frm`` naming a measurement reaches the transform outputs scoped by
        that measurement's point (an ``aq.Transform`` whose ``for_each``
        query ends at a measurement)::

            q.measurement(alias="turbidity").measurement(frm="turbidity", transform="spikes", port="count")

        ``ref`` keeps only the given streams: a reference URI, a
        :class:`~acquirium.Client.streams.Stream`, or a list of either (an
        empty list matches nothing)::

            aq.query().measurement(stream=aq.stream("hist", "FT_feed")).dataframe()

        Extra keyword arguments are attribute filters applied to the new
        measurement node(s), same as ``where()``::

            q.measurement(quantity_kind="mass flow rate", medium=Not("brine"))
        """
        g = self.query_graph
        instance_uri = self._normalize_instance_uri(uri)
        if "ref" in attrs:
            # the deprecated name of ``stream=``
            if stream is not None:
                raise TypeError("got both 'ref' and 'stream'; use 'stream' only")
            warn_deprecated("ref", "stream")
            stream = attrs.pop("ref")
        refs = self._normalize_refs(stream)

        if isinstance(frm, (list, tuple)) and direction is not None:
            raise ValueError("measurement: frm list only combines with the non-directional form")

        if direction is not None and not include_connection_points:
            raise ValueError(
                "measurement: include_connection_points=False only applies to the "
                "non-directional form (directional traversal scopes connection "
                "points by the direction rule)"
            )

        if nearest is None:
            nearest = direction is not None

        if direction is not None:
            if direction not in _DIRECTIONS:
                raise ValueError(f"measurement: direction must be one of {_DIRECTIONS}, got {direction!r}")
            src_id = self._source_id(frm, verb="measurement")
            src_alias = self._src_alias(src_id)

            # The intermediate node is every entity and connection within
            # max_depth flow steps, plus the source's own outlet (downstream)
            # or inlet (upstream) connection points. The data edge is the
            # ordinary one-hop measurement edge, so each intermediate node
            # contributes its own points and the points on all of its
            # connection points, inlet and outlet alike.
            own_cp = str(S223.OutletConnectionPoint if direction == "downstream"
                         else S223.InletConnectionPoint)
            mid_id = self._next_id()
            g = g.with_node(QueryNode(id=mid_id,
                                      alias=self._unique_alias(g, f"{src_alias}_{direction}_entity")))
            g = g.with_edge(QueryEdge(source_id=src_id, target_id=mid_id,
                                      hops=max_depth, direction=direction, own_cp_class=own_cp,
                                      nearest=bool(nearest)),
                            new_pointer=mid_id)

            data_id = mid_id + 1
            data_alias = (self._require_free_alias(g, alias, verb="measurement") if alias is not None
                          else self._unique_alias(g, f"{src_alias}_{direction}_data"))
            g = g.with_node(QueryNode(id=data_id, alias=data_alias,
                                      constraints={"is_data_node": True}))
            g = g.with_edge(QueryEdge(source_id=mid_id, target_id=data_id, hops=1),
                            new_pointer=data_id)
            g = g.with_data_node(DataNodeInfo(node_id=data_id, refs=refs))
            g = self._pin_uri(g, [data_id], instance_uri)
            if attrs:
                g = self._apply_attrs(g, [data_id], self._resolve_attr_values(attrs))
            return self._with_graph(g)

        if frm is None and not g.nodes:
            # Root form: every measurement point in the plant, no entity
            # anchor (what ``Acquirium.find_all_data()`` builds). A standalone data node —
            # still bounded by the external-reference requirement.
            new_id = self._next_id()
            if alias is not None:
                self._require_free_alias(g, alias, verb="measurement")
            g = g.with_node(QueryNode(id=new_id, alias=alias if alias is not None else "data",
                                      constraints={"is_data_node": True}))
            g = g.with_data_node(DataNodeInfo(node_id=new_id, refs=refs))
            g = self._pin_uri(g, [new_id], instance_uri)
            if attrs:
                g = self._apply_attrs(g, [new_id], self._resolve_attr_values(attrs))
            return self._with_graph(g)

        if isinstance(frm, str) and frm.strip().lower() in {"*", "all"}:
            if not g.nodes:
                raise ValueError("measurement(frm='*'): query has no nodes to expand from")
            src_ids = sorted(nid for nid in g.nodes if nid not in g.data_nodes)
        elif isinstance(frm, (list, tuple)):
            src_ids = []
            for f in frm:
                sid = g.aliases.get(f) if isinstance(f, str) else None
                if sid is None:
                    raise ValueError(f"measurement: unknown alias {f!r} in frm list")
                if sid not in src_ids:
                    src_ids.append(sid)
            if not src_ids:
                raise ValueError("measurement: frm list is empty")
        else:
            src_ids = [self._source_id(frm, verb="measurement")]

        created: List[int] = []
        for i, src_id in enumerate(src_ids):
            src_alias = g.aliases_reverse.get(src_id, str(src_id))
            if alias is None:
                a = self._unique_alias(g, f"{src_alias}_data")
            else:
                a = alias if i == 0 else f"{alias}_{i}"
                self._require_free_alias(g, a, verb="measurement")
            new_id = max(g.nodes, default=-1) + 1
            g = g.with_node(QueryNode(id=new_id, alias=a, constraints={"is_data_node": True}))
            if src_id in g.data_nodes:
                # From a measurement: the transform outputs scoped by that point.
                edge = QueryEdge(source_id=src_id, target_id=new_id, hops=1,
                                 predicates=[f"^{OUTPUT_SCOPE}"], cp_union=False)
            else:
                edge = QueryEdge(source_id=src_id, target_id=new_id, hops=1,
                                 cp_union=include_connection_points)
            g = g.with_edge(edge, new_pointer=new_id)
            g = g.with_data_node(DataNodeInfo(node_id=new_id, refs=refs))
            created.append(new_id)

        g = self._pin_uri(g, created, instance_uri)
        if attrs:
            g = self._apply_attrs(g, created, self._resolve_attr_values(attrs))
        return self._with_graph(g)

    @staticmethod
    def _normalize_refs(ref: Any) -> Optional[tuple]:
        """``measurement(stream=)`` as a tuple of unique reference URIs (None: no filter)."""
        if ref is None:
            return None
        items = list(ref) if isinstance(ref, (list, tuple, set, frozenset)) else [ref]
        refs = tuple(dict.fromkeys(str(getattr(r, "stream_uri", r)) for r in items))
        for r in refs:
            # the URIs go into a VALUES block verbatim, so nothing that could
            # close the IRI or the block gets through
            if not _is_uri(r) or any(c in r for c in '<>"{}|\\^` \t\n\r'):
                raise ValueError(
                    f"measurement: stream must be stream URIs or Stream handles, got {r!r}"
                )
        return refs

    @staticmethod
    def _pin_uri(g: QueryGraph, node_ids: List[int], instance_uri: str | None) -> QueryGraph:
        """Constrain each node to one instance; a no-op without a URI."""
        if instance_uri is None:
            return g
        pointer = g.current_pointer
        for nid in node_ids:
            node = g.nodes[nid]
            g = g.with_node(QueryNode(id=nid, alias=node.alias,
                                      constraints={**node.constraints, "instance_uri": instance_uri}))
        # with_node() moves the pointer to the node it writes; put it back.
        return QueryGraph(
            nodes=g.nodes, edges=g.edges, aliases=g.aliases, aliases_reverse=g.aliases_reverse,
            current_pointer=pointer, data_nodes=g.data_nodes, selects=g.selects,
        )

    def _lower_context_via(self, via: Any) -> tuple:
        """Turn ``context(via=...)`` into ``(chains, name)``.

        ``via`` is a registry name (``explore.relations.RELATIONS``), a single
        predicate (URI or free text, ``"^"`` inverts), a list of predicates
        (alternatives, one step each), or an explicit tuple of step chains in
        the program IR. Every form is one fixed step.
        """
        if isinstance(via, str) and via in RELATIONS:
            return RELATIONS[via], via
        if isinstance(via, str):
            pred = via.strip()
            inverted = pred.startswith("^")
            core = pred[1:] if inverted else pred
            if not core:
                raise ValueError("context: empty via predicate")
            if not _is_uri(core):
                core = self._resolve_one(core, "predicate", (
                    f"context: {via!r} is neither a registered relation "
                    f"({', '.join(RELATIONS)}) nor a resolvable predicate"
                ))
            return ((((_invert(core) if inverted else core), None),),), "context"
        if isinstance(via, (list, tuple)) and via and all(isinstance(c, tuple) for c in via):
            return tuple(via), "context"
        if isinstance(via, (list, tuple)) and via:
            preds = [
                _invert(self._as_uri(str(p)[1:], 'predicate')) if str(p).startswith("^")
                else self._as_uri(p, "predicate")
                for p in via
            ]
            return tuple(((p, None),) for p in preds), "context"
        raise ValueError(
            "context: via must be a relation name, a predicate, a list of "
            "predicates, or a tuple of step chains"
        )

    def context(self, cls: str | URIRef | None = None, *, uri: str | URIRef | None = None,
                alias: Optional[str] = None, frm: Optional[str] = None,
                via: Any = "entity", **attrs: Any) -> "Query":
        """Add the entity a measurement is about and point at it.

        The reverse of ``measurement()``: from a data node, add the entity
        node reached through a named relation and move the pointer there.
        The new node is a normal entity node (alias, ``where(target=)``,
        ``include()``, further ``related()`` steps, ``DataObject.by()``).

        - ``cls``: class URI or free text for the entity; ``uri`` pins one
          instance. Both optional: with neither, the node matches whatever
          the relation reaches (``include("type")`` shows what that is).
        - ``frm``: alias of the data node (default: current pointer, which
          must be a data node; from an entity node use ``related()``).
        - ``via``: which relation. A name from ``explore.relations.RELATIONS``
          (``"entity"``: the entity the point hangs off, directly or through a
          connection point; ``"upstream"`` / ``"downstream"``: the entity the
          point is directly downstream / upstream of, e.g. the pump feeding a
          pipe the pressure sits on), or an explicit predicate, list of
          predicates, or tuple of step chains. Always one fixed step, compiled
          to plain SPARQL.
        - Keyword arguments filter the new node like ``where()``.

        Default alias is ``<data alias>_<relation>`` (``data_entity``). A point
        reached from several entities yields several rows::

            aq.query().measurement(quantity_kind="pressure").context(process="reverse osmosis")
            aq.query().measurement(quantity_kind="pressure").context("pump", via="upstream")
        """
        instance_uri = self._normalize_instance_uri(uri)
        g = self.query_graph
        src_id = self._source_id(frm, verb="context")
        if src_id not in g.data_nodes:
            raise ValueError(
                f"context: source {self._src_alias(src_id)!r} is not a measurement node; "
                f"context() starts from a data node (use related() from an entity)"
            )
        chains, name = self._lower_context_via(via)

        constraints: Dict[str, Any] = {}
        if cls is not None:
            constraints["rdf_class"] = self._as_uri(cls, "class")
        if instance_uri is not None:
            constraints["instance_uri"] = instance_uri
        new_id = self._next_id()
        if alias is not None:
            self._require_free_alias(g, alias, verb="context")
        else:
            alias = self._unique_alias(g, f"{self._src_alias(src_id)}_{name}")
        g = g.with_node(QueryNode(id=new_id, alias=alias, constraints=constraints))
        g = g.with_edge(QueryEdge(source_id=src_id, target_id=new_id, hops=1,
                                  relation=chains, relation_name=name),
                        new_pointer=new_id)
        q2 = self._with_graph(g)
        if attrs:
            q2 = q2._with_graph(q2._apply_attrs(q2.query_graph, [new_id], q2._resolve_attr_values(attrs)))
        return q2

    def alias(self, name: str) -> "Query":
        """Name the current node (Cypher AS / Gremlin as-step).

        The previous alias keeps working as an alternative handle; display
        uses the latest name::

            aq.query().entity("reverse osmosis membrane").alias("ro")
        """
        g = self.query_graph
        if g.current_pointer is None:
            raise ValueError("alias: no current node (start with entity())")
        node = g.nodes[g.current_pointer]
        owner = g.aliases.get(name)
        if name in _RESERVED_ALIASES or (owner is not None and owner != node.id):
            self._require_free_alias(g, name, verb="alias")
        return self._with_graph(g.with_node(replace(node, alias=name)))

    def where(self, target: "str | Expr | None" = None, *exprs: Expr, **attrs: Any) -> "Query":
        """Filter a node by attributes: kwargs, expressions, or both (AND).

        - ``target``: alias to filter (default: current pointer); ``"*"``
          applies to every measurement node.
        - Kwargs are the shorthand for equality. Values may be URIs, free
          text (server-resolved), lists (OR), or wrapped in :class:`Not`::

              q.where(quantity_kind="mass flow rate", medium=Not("brine"))

        - Expressions on ``aq.attr`` carry comparisons and boolean logic
          (see ``explore.expr``)::

              q.where(aq.attr.product_info.year >= 2015, unit="mg/L")
              q.where((aq.attr.product_info.year >= 2015) | (aq.attr.manufacturer == "Siemens"))

          A bare ``==`` / ``!=`` / ``is_in`` expression is the same filter as
          the kwarg form and compiles identically.
        """
        if isinstance(target, Expr):
            exprs = (target,) + exprs
            target = None
        for e in exprs:
            if not isinstance(e, Expr):
                raise TypeError(f"where: expected an attribute expression, got {e!r}")
        exprs, attrs = self._fold_equalities(exprs, attrs)
        if not attrs and not exprs:
            raise ValueError('where: provide at least one attribute filter, e.g. where(medium="water")')
        resolved = self._resolve_attr_values(attrs) if attrs else {}
        resolved_exprs = self._resolve_expr_values(exprs) if exprs else ()
        g = self.query_graph
        if isinstance(target, str) and target.strip().lower() in {"*", "all"}:
            ids = sorted(g.data_nodes)
            if not ids:
                raise ValueError("where: no measurement nodes to filter")
        else:
            nid = g.resolve_alias(target)
            if nid is None:
                raise ValueError(
                    f"where: unknown target alias {target!r}" if target is not None
                    else "where: no current node (start with entity())"
                )
            ids = [nid]
        if resolved:
            g = self._apply_attrs(g, ids, resolved)
        if resolved_exprs:
            g = self._apply_exprs(g, ids, resolved_exprs)
        return self._with_graph(g)

    @staticmethod
    def _fold_equalities(exprs: "tuple[Expr, ...]", attrs: Dict[str, Any]) -> tuple:
        """Move top-level ``==`` / ``!=`` / ``is_in`` terms into the kwargs.

        They are the same filter, so they compile to the same triple
        patterns the kwargs do. An attribute already given as a kwarg stays
        an expression, so two conditions on one attribute both apply.
        """
        attrs = dict(attrs)
        kept: List[Expr] = []
        for e in exprs:
            if isinstance(e, Compare) and e.op in ("==", "!=", "in") and e.attr not in attrs:
                attrs[e.attr] = (Not(e.value) if e.op == "!=" else
                                 list(e.value) if e.op == "in" else e.value)
            else:
                kept.append(e)
        return tuple(kept), attrs

    def _column_target(self, g: QueryGraph, name: str, of: Optional[str]) -> tuple:
        """Resolve a column spec to ("attr", nid, attr_name) or ("node", nid).

        Bare registry attribute names win over aliases; ``"alias.attr"``
        targets an attribute of a specific node.
        """
        registry = self.registry
        if "." in name:
            alias, _, attr_name = name.partition(".")
            if alias in g.aliases and (attr_name in registry or registry.is_group(attr_name)):
                return ("attr", g.aliases[alias], attr_name)
        if name in registry or registry.is_group(name):
            nid = g.resolve_alias(of)
            if nid is None:
                raise ValueError(
                    f"unknown alias {of!r}" if of is not None
                    else "no current node (start with entity())"
                )
            return ("attr", nid, name)
        if name in g.aliases:
            return ("node", g.aliases[name])
        raise ValueError(
            f"unknown column {name!r}: not an attribute ({sorted(registry)}) "
            f"or a node alias ({sorted(g.aliases)})"
        )

    def _set_dropped(self, g: QueryGraph, nid: int, dropped: bool) -> QueryGraph:
        node = g.nodes[nid]
        constraints = dict(node.constraints)
        if dropped:
            constraints["dropped"] = True
        else:
            constraints.pop("dropped", None)
        ptr = g.current_pointer
        return replace(g.with_node(replace(node, constraints=constraints)),
                       current_pointer=ptr)

    def include(self, *names: str, of: Optional[str] = None,
                required: bool = False, type: Any = None, strict: bool = True) -> "Query":
        """Include columns: attribute values (``alias.attr`` columns) or a
        previously ``drop()``ed node's column (un-drop).

        ``of`` targets a node by alias (default: current pointer); dotted
        ``"alias.attr"`` targets explicitly. Attribute values bind OPTIONALly
        (``None`` where absent) unless ``required=True``.

        Columns are typed from the graph: an integer is ``Int64``, a date
        ``Date``, a list one ``pl.List`` cell per node, a parent key one
        ``pl.Struct`` cell. A column whose values do not fit one dtype
        (``2019`` on one node and ``"2019"`` on another, a dict here and a
        string there) is ``pl.Object`` by default, every cell the value as
        written. ``type=`` casts the named columns instead: ``"string"``,
        ``"int"``, ``"float"``, ``"bool"``, ``"date"``, ``"datetime"``,
        ``"struct"`` (non-dict cells become null) or ``"object"``; list
        cells are cast element by element. ``strict=True`` raises on a value
        that does not convert, ``strict=False`` makes it null, as in polars::

            q.include("product_info.year", type="int")
            q.include("tags", type="float", strict=False)

        ``"all"`` expands to the node's usual metadata attributes. ``type``,
        ``cp_type`` and ``transform`` are left out, and so is ``label`` on
        measurement nodes, which already show it. A node with several values
        for one attribute (two media, say) yields one row per value::

            q.include("medium", "unit")             # attrs of the current node
            q.include("unit", required=True)        # only rows with a unit
            q.include("ro.process")                 # attr of another node
            q.include("Backwash")                   # un-drop a hidden node
            q.include("all")                        # every attr of the current node
            q.include("all", of="ro")               # every attr of another node
        """
        if type is not None:
            normalize_type(type)  # fail here, not at metadata()
        if not names:
            raise ValueError('include: provide at least one column name, e.g. include("medium")')
        names = tuple(_path_name(n) for n in names)
        g = self.query_graph
        if "all" in names:
            nid = g.resolve_alias(of)
            if nid is None:
                raise ValueError(
                    f"include: unknown alias {of!r}" if of is not None
                    else "include: no current node (start with entity())"
                )
            g = replace(g, object_all=tuple(set(g.object_all) | {nid}))
            # an entity node takes every attribute; a measurement node the
            # measurement ones
            kind = "data" if nid in g.data_nodes else "entity"
            expanded = [a.name for a in self._node_attrs(g, nid)
                        if a.name not in NOT_IN_ALL[kind]]
            names = tuple(n for name in names
                          for n in (expanded if name == "all" else [name]))
        for name in names:
            try:
                target = self._column_target(g, name, of)
            except ValueError as e:
                raise ValueError(f"include: {e}") from None
            if target[0] == "node":
                g = self._set_dropped(g, target[1], False)
                continue
            _, nid, attr_name = target
            self._check_applies(g, nid, attr_name, "include")
            g = g.with_select(nid, attr_name, required, type=type, strict=strict)
            g = replace(g, object_excluded=tuple(item for item in g.object_excluded if item != (nid, attr_name)))
        return self._with_graph(g)

    def drop(self, *names: str) -> "Query":
        """Drop columns: a node (kept in the pattern, hidden from the
        output) or a previously ``include()``d attribute (un-include).

        No arguments drops the current node. Since a dropped node's variable
        leaves the SELECT, rows that differed only in it collapse::

            q.drop()                 # current node
            q.drop("Backwash")       # node by alias
            q.drop("unit")           # un-include an attr of the current node
            q.drop("ro.process")     # un-include an attr of another node
        """
        g = self.query_graph
        names = tuple(_path_name(n) for n in names)
        if not names:
            if g.current_pointer is None:
                raise ValueError("drop: no current node (start with entity())")
            return self._with_graph(self._set_dropped(g, g.current_pointer, True))
        for name in names:
            try:
                target = self._column_target(g, name, None)
            except ValueError as e:
                raise ValueError(f"drop: {e}") from None
            if target[0] == "node":
                g = self._set_dropped(g, target[1], True)
            else:
                _, nid, attr_name = target
                g = replace(
                    g,
                    selects=tuple(e for e in g.selects if not (e[0] == nid and e[1] == attr_name)),
                    casts=tuple(c for c in g.casts if not (c[0] == nid and c[1] == attr_name)),
                    object_excluded=g.object_excluded + ((nid, attr_name),),
                )
        return self._with_graph(g)

    def with_columns(self, *specs: str, of: Optional[str] = None,
                     required: bool = False, type: Any = None, strict: bool = True) -> "Query":
        """Unified column control: plain names include, ``"-"``-prefixed drop.

        Each spec is an attribute name, a node alias, or ``"alias.attr"`` —
        exactly what ``include()``/``drop()`` accept::

            q.with_columns("unit", "-Backwash")       # add unit, hide node
            q.with_columns("ro.process", "-m.unit")   # targeted add/remove
            q.with_columns("Backwash")                # un-drop
        """
        if not specs:
            raise ValueError("with_columns: provide at least one column spec")
        q = self
        for spec in specs:
            if spec.startswith("-"):
                q = q.drop(spec[1:])
            else:
                q = q.include(spec, of=of, required=required, type=type, strict=strict)
        return q

    def refocus(self, alias: str) -> "Query":
        """Repoint the query at an existing node by alias."""
        nid = self.query_graph.aliases.get(alias)
        if nid is None:
            raise ValueError(f"at: unknown alias {alias!r}")
        return self._with_graph(replace(self.query_graph, current_pointer=nid))

    # ---------- writes ----------

    def _log_targets(self, alias: Optional[str], *, verb: str) -> List[str]:
        """URIs a logbook call addresses: the current node's matches, one
        alias's matches, or every node's with ``alias="*"``."""
        g = self.query_graph
        if alias == "*":
            return self.resolved_nodes()
        if alias is None:
            if g.current_pointer is None:
                raise ValueError(
                    f"{verb}: the query has no nodes; pass alias= or use "
                    "Acquirium.insert_log()/read_logs() for plant-level notes"
                )
            alias = g.aliases_reverse.get(g.current_pointer, str(g.current_pointer))
        if g.resolve_alias(alias) is None:
            raise KeyError(f"{verb}: alias {alias!r} not in query; available: {sorted(g.aliases)}")
        return self.resolved_nodes(alias=alias)

    def insert_log(
        self,
        message: str,
        *,
        alias: Optional[str] = None,
        observation_start: "datetime | str | None" = None,
        observation_end: "datetime | str | None" = None,
    ) -> List[str]:
        """Write a logbook note on every entity the query matches.

        The note goes to the current node's matches, to ``alias``'s, or to
        every node's with ``alias="*"``. Returns the URIs written to; a
        query that matches nothing raises ``ValueError`` rather than
        logging to no one.
        """
        uris = self._log_targets(alias, verb="insert_log")
        if not uris:
            raise ValueError("insert_log: the query matches no entities")
        now = datetime.now(timezone.utc).isoformat()
        for uri in uris:
            self.client.insert_log(
                property_uri=uri,
                log_message=message,
                log_time=now,
                observation_start=_iso(observation_start),
                observation_end=_iso(observation_end),
            )
        return uris

    def read_logs(
        self,
        *,
        alias: Optional[str] = None,
        log_time_start: "datetime | str | None" = None,
        log_time_end: "datetime | str | None" = None,
        observation_start: "datetime | str | None" = None,
        observation_end: "datetime | str | None" = None,
    ) -> pl.DataFrame:
        """Read the logbook notes of every entity the query matches.

        Same targeting as :meth:`insert_log`. Returns a frame with
        ``property_uri``, ``message``, ``log_time``, ``observation_start`` and
        ``observation_end``, oldest first.
        """
        schema = {
            "property_uri": pl.Utf8,
            "message": pl.Utf8,
            "log_time": pl.Datetime(time_zone="UTC"),
            "observation_start": pl.Datetime(time_zone="UTC"),
            "observation_end": pl.Datetime(time_zone="UTC"),
        }
        rows: list[dict] = []
        for uri in self._log_targets(alias, verb="read_logs"):
            for entry in self.client.query_logs(
                property_uri=uri,
                log_time_start=_iso(log_time_start),
                log_time_end=_iso(log_time_end),
                observation_start=_iso(observation_start),
                observation_end=_iso(observation_end),
            ):
                rows.append(entry.to_dict())
        if not rows:
            return pl.DataFrame(schema=schema)
        return (pl.concat([pl.DataFrame(r, schema=schema) for r in rows], how="vertical")
                .select(list(schema)).sort("log_time"))

    def insert_metadata(self, values: Dict[str, Any], *, of: Optional[str] = None,
                        include_dependencies: bool = True) -> dict:
        """Attach the same metadata to every node the pattern matches.

        ``of`` targets a node by alias (default: current pointer). The
        pattern runs, and the value map is written on each matched node as
        :meth:`Acquirium.insert_metadata` would, in one update::

            (aq.query().entity("Valve").measurement()
               .where(unit="mg/L")
               .insert_metadata({"reviewed": True}))

        Returns the server's result with ``nodes``, the number written.
        """
        g = self.query_graph
        nid = g.resolve_alias(of)
        if nid is None:
            raise ValueError(
                f"insert_metadata: unknown alias {of!r}" if of is not None
                else "insert_metadata: no current node (start with entity())"
            )
        alias = g.aliases_reverse.get(nid, str(nid))
        uris = self.resolved_nodes(alias=alias, include_dependencies=include_dependencies)
        return self.client.insert_metadata({uri: values for uri in uris})

    # ---------- faceted exploration ----------

    def options(self, attr_name: str, *, of: Optional[str] = None,
                include_dependencies: bool = True) -> pl.DataFrame:
        """Distinct values of one attribute across the current matches, with counts.

        Runs immediately (one aggregation query) and returns a polars frame
        ``[<attr_name>, count]`` sorted by count, where count is the number
        of distinct matched nodes carrying that value::

            aq.query().entity("Equipment").measurement(frm="*").options("quantity_kind")
        """
        registry = self.registry
        attr_name = _path_name(attr_name)
        if attr_name not in registry:
            raise ValueError(f"unknown attribute {attr_name!r}; known: {sorted(registry)}")
        g = self.query_graph
        nid = g.resolve_alias(of)
        if nid is None:
            raise ValueError(
                f"options: unknown alias {of!r}" if of is not None
                else "options: no current node (start with entity())"
            )
        attr = registry[attr_name]
        self._check_applies(g, nid, attr_name, "options")

        cache_key = f"options:{attr_name}:{nid}:{include_dependencies}"
        if self.cache.get(cache_key) is None:
            self._fill_options([attr], nid, include_dependencies)
        return self.cache[cache_key]

    def _fill_options(self, attrs: List[Any], nid: int, include_dependencies: bool) -> None:
        """Compute the ``options()`` frames of ``attrs`` on node ``nid`` into
        the cache, with one lookup per 500 matched nodes however many
        attributes there are (``facets()`` asks for all of them at once).

        Two-phase: the pattern runs once through execute() (program edges
        BFS-resolved, result cached and shared with metadata()); attribute
        values come from a flat VALUES-anchored lookup and the counting
        happens here. The store only does index lookups — no server-side
        GROUP BY over the whole pattern.
        """
        res = self.execute(include_dependencies=include_dependencies)
        cols = res.get("columns", [])
        col = f"v{nid}"
        uris: List[str] = []
        if col in cols:
            idx = cols.index(col)
            seen: set = set()
            for r in res.get("rows", []):
                val = r[idx]
                if val is None:
                    continue
                s = str(val)
                if s not in seen and _is_uri(s):
                    seen.add(s)
                    uris.append(s)

        # predicate -> the attributes it feeds (tags.0 feeds tags.0 and tags)
        by_pred: Dict[str, List[str]] = {}
        for attr in attrs:
            for p in attr.predicates:
                by_pred.setdefault(str(p), []).append(attr.name)
        preds = " ".join(f"<{p}>" for p in by_pred)
        # per attribute, keyed by (value, its Python type): the date
        # 2024-03-12 and the string "2024-03-12" are two values, as they are
        # in the graph
        counts: Dict[str, Dict[tuple, set]] = {attr.name: {} for attr in attrs}
        for i in range(0, len(uris), 500):
            chunk = " ".join(f"<{u}>" for u in uris[i:i + 500])
            sparql = (
                f"SELECT ?v ?opt ?p\nWHERE {{\n  VALUES ?v {{ {chunk} }}\n"
                f"  VALUES ?p {{ {preds} }}\n  ?v ?p ?opt .\n}}"
            )
            lookup = self.client.sparql_query(sparql, include_dependencies=include_dependencies)
            lcols = lookup.get("columns", [])
            vi = lcols.index("v") if "v" in lcols else 0
            oi = lcols.index("opt") if "opt" in lcols else 1
            pi = lcols.index("p") if "p" in lcols else None
            for r, d in zip(lookup.get("rows", []), result_datatypes(lookup)):
                if r[oi] is None or r[vi] is None:
                    continue
                dt = d[oi] if oi < len(d) else None
                if dt == IRI or (dt is None and _is_uri(str(r[oi]))):
                    value: Any = self._compact_uri_safe(str(r[oi]))
                else:
                    value = parse_cell(r[oi], dt)
                # a result without ?p (a test double) answers for every attribute
                names = by_pred.get(str(r[pi]), ()) if pi is not None else counts
                for name in names:
                    counts[name].setdefault((value, type(value).__name__), set()).add(str(r[vi]))

        for name, by_value in counts.items():
            ranked = sorted(by_value.items(), key=lambda kv: (-len(kv[1]), str(kv[0][0]), kv[0][1]))
            values = [v for (v, _), _ in ranked]
            dtype = column_dtype(values)
            self.cache[f"options:{name}:{nid}:{include_dependencies}"] = pl.DataFrame(
                {name: pl.Series(name, coerce(values, dtype), dtype=dtype),
                 "count": pl.Series("count", [len(nodes) for _, nodes in ranked], dtype=pl.Int64)},
            )

    def facets(self, *, of: Optional[str] = None, include_dependencies: bool = True) -> "FacetSummary":
        """Value counts for every attribute applicable to a node, with fallback.

        For each applicable registry attribute: values matched by the
        current pattern; if none, model-wide usage; if still none (and the
        attribute has a bounded vocabulary), the ontology's taxonomy. The
        summary prints compactly and indexes like a dict::

            f = q.facets()
            f                    # notebook overview
            f["quantity_kind"]   # full polars frame [value, count]
        """
        from acquirium.Client.explore.facets import FacetSummary, model_options, vocab_options

        g = self.query_graph
        nid = g.resolve_alias(of)
        if nid is None:
            raise ValueError(
                f"facets: unknown alias {of!r}" if of is not None
                else "facets: no current node (start with entity())"
            )
        alias = g.aliases_reverse.get(nid, str(nid))
        version = self.client.graph_version()

        summary = FacetSummary(node_alias=alias)
        # id: one value per node, nothing to count
        attrs = [a for a in self._node_attrs(g, nid) if a.name != "id"]
        missing = [a for a in attrs if f"options:{a.name}:{nid}:{include_dependencies}" not in self.cache]
        if missing:
            self._fill_options(missing, nid, include_dependencies)
        for attr in attrs:
            name = attr.name
            if attr.datatypes:          # a user attribute: show its type
                summary.dtypes[name] = str(self._leaf_dtype(name))
            df = self.options(name, of=alias, include_dependencies=include_dependencies)
            scope = "matched"
            if df.height == 0:
                pairs = model_options(self.client, attr, version)
                scope = "model"
                if not pairs:
                    pairs = vocab_options(self.client, attr, version)
                    scope = "vocabulary"
                df = pl.DataFrame(
                    {name: [self._compact_uri_safe(v) for v, _ in pairs],
                     "count": [c for _, c in pairs]},
                    schema={name: pl.String, "count": pl.Int64},
                )
            summary.frames[name] = df
            summary.scopes[name] = scope
        return summary

    # ---------- terminals ----------

    def _leaf_dtype(self, name: str) -> pl.DataType:
        """The column dtype an attribute takes, from the datatypes the graph
        holds for it: a list attribute is a ``List`` of that, a mixture
        ``Object``; a built-in (nothing discovered) is ``String``."""
        attr = self.registry[name]
        if not attr.datatypes:
            return pl.String
        base = dtype_for_datatypes(attr.datatypes) or pl.String
        if is_list_attr(attr):
            return pl.Object if base == pl.Object else pl.List(base)
        return base

    def schema(self) -> pl.Schema:
        """The polars schema ``metadata()`` will return, without running the query.

        Node columns are ``String`` (CURIEs); a measurement node also has an
        ``alias.label`` column. Attribute columns are typed from what the
        graph holds for the attribute: one datatype gives its dtype,
        integer and float give ``Float64``, any other mixture ``Object``; a
        list attribute is a ``List`` of that, a parent key a ``Struct`` of
        its children, and a key that is both a value and a group ``Object``.
        A cast asked for with ``include(type=)`` shows as the cast dtype.
        Built-in attributes are ``String``.

        ``metadata()`` agrees with it, with one exception: an
        ``alias.label`` column that is null on every row is dropped.
        """
        registry = self.registry
        g = self.query_graph
        _, select_parts, _ = compile_parts(g, registry)
        leaf_selects, group_selects = self._expanded_selects()
        casts = {(nid, name): type_ for nid, name, type_, _ in g.casts}
        explicit = {(nid, name) for nid, name, _ in g.selects}
        leaf_of_var = {attr_var(nid, name)[1:]: (nid, name) for nid, name, _ in leaf_selects}

        def typed(nid: int, name: str, dtype: pl.DataType) -> pl.DataType:
            return _cast_dtype(dtype, casts[(nid, name)]) if (nid, name) in casts else dtype

        def group_dtype(gname: str, children: List[str]) -> pl.DataType:
            if gname in registry:
                return pl.Object   # a plain value on some nodes, a dict on others

            def build(sub: Any) -> pl.DataType:
                if not isinstance(sub, dict):
                    return sub
                fields = [pl.Field(k, build(v)) for k, v in sub.items()]
                return pl.Object if any(f.dtype == pl.Object for f in fields) else pl.Struct(fields)

            return build(_path_tree({c[len(gname) + 1:]: self._leaf_dtype(c) for c in children}))

        out: Dict[str, pl.DataType] = {}
        for var in select_parts:
            col = var.lstrip("?")
            if col.startswith(("ext", "unit", "attrp", "lbl")):
                continue   # internals; a label is placed right after its node
            alias = self._col_name_to_alias(col)
            if col.startswith("v"):
                out[alias] = pl.String
                if int(col[1:]) in g.data_nodes:
                    out[f"{alias}.label"] = pl.String
                continue
            if col not in leaf_of_var:
                out[alias] = pl.String
                continue
            nid, lname = leaf_of_var[col]
            node_alias = g.aliases_reverse.get(nid, f"v{nid}")
            # a child of a parent key: the struct stands where its first
            # child is, and the child keeps a column only when included itself
            for gnid, gname, children in group_selects:
                if gnid != nid or (lname != gname and lname not in children):
                    continue
                struct_col = f"{node_alias}.{gname}"
                if struct_col not in out:
                    out[struct_col] = typed(gnid, gname, group_dtype(gname, children))
                if (nid, lname) not in explicit or lname == gname:
                    break
            else:
                out[alias] = typed(nid, lname, self._leaf_dtype(lname))
        return pl.Schema(out)

    def to_sparql(self) -> str:
        """The query as SPARQL. A query built without a client must be bound first."""
        if self.unresolved:
            names = ", ".join(repr(text) for text in self.unresolved)
            raise ValueError(f"the query names {names}, which only a client can resolve; bind it first")
        return compile_sparql(self.query_graph, self.registry)

    @property
    def unresolved(self) -> tuple:
        """The texts this query still names, built without a client; see ``bind``."""
        texts: list = []

        def note(term: Unresolved) -> Unresolved:
            texts.append(term.text)
            return term

        _map_unresolved(self.query_graph, note)
        return tuple(dict.fromkeys(texts))

    def bind(self, client: "AcquiriumClient") -> "Query":
        """This query on ``client``, with every text it was built with resolved.

        A query built with ``aq.Query()`` keeps texts such as
        ``entity("pump")`` unresolved, since it has no client. The server
        binds each configured transform's queries when it installs
        them, in process (``ManagerReads``), and ``client.preview`` binds
        with the caller's client.
        Raises the same ``ValueError`` the builder would have raised with a
        client, when a text matches nothing.
        """
        # One answer per request: the same text in several places, or both
        # directions of a predicate, is resolved once.
        answers: Dict[str, str] = {}
        records: Dict[str, dict] = {}

        def swap(term: Unresolved) -> str:
            if term.request not in answers:
                answers[term.request] = self._answer(json.loads(term.request), client, records)
            return f"^{answers[term.request]}" if term.inverted else answers[term.request]

        return Query(client=client, query_graph=_map_unresolved(self.query_graph, swap),
                     selected_view=self.selected_view)

    @staticmethod
    def _answer(request: dict, client: "AcquiriumClient", records: Dict[str, dict]) -> str:
        """Resolve one ``Unresolved`` request, as the builder would have."""
        if "curie" in request:
            try:
                return client.expand_uri(request["curie"])
            except Exception as e:
                # An id that only looks like a CURIE matches as given.
                if request.get("optional"):
                    return request["curie"]
                raise ValueError(f"{request['error']}: {e}") from e
        if "record" in request:
            # Siblings share one joint call, so each disambiguates the others.
            key = json.dumps(request["record"], sort_keys=True)
            if key not in records:
                records[key] = client.resolve({name: tuple(item) for name, item in request["record"].items()},
                                              min_score=RESOLVE_MIN_SCORE)
            found = records[key].get(request["key"])
        else:
            found = client.resolve(request["text"], request["kind"], min_score=RESOLVE_MIN_SCORE)
        if found is None:
            raise ValueError(request["error"])
        return found

    def execute(self, include_dependencies: bool = True) -> dict:
        """Execute the compiled SPARQL against the metadata graph (cached).

        Resolve traversal-program edges (via expressions or ``via="any"``)
        with a client-side breadth-first search, then bind the resulting
        source-target pairs in SPARQL. For a nearest directional edge,
        query candidates in distance order and keep the first place that
        satisfies the complete query for each source.
        """
        cache_key = f"execute_{include_dependencies}"
        if self.cache.get(cache_key) is None:
            g = self.query_graph
            if any(getattr(e, "patterns", None) and e.value_pairs is None for e in g.edges):
                from acquirium.Client.explore.traverse import resolve_program_edges
                g = resolve_program_edges(g, self.client, self.registry)
            if any(e.direction is not None and e.nearest for e in g.edges):
                from acquirium.Client.explore.places import execute_placed
                self.cache[cache_key] = execute_placed(g, self.client, include_dependencies, self.registry)
            else:
                self.cache[cache_key] = self.client.sparql_query(
                    compile_sparql(g, self.registry),
                    include_dependencies=include_dependencies,
                )
        return self.cache[cache_key]

    def to_dict(self) -> dict:
        """Return a JSON-serializable representation of this query graph.

        Used by declarative clients to store the query alongside their
        specification. ``Not`` markers serialize as
        ``{"not": value}``; via-programs serialize as nested lists.
        """
        def safe(v: Any) -> Any:
            if isinstance(v, Not):
                return {"not": safe(v.value)}
            if isinstance(v, (list, tuple)):
                return [safe(x) for x in v]
            if isinstance(v, dict):
                return {str(k): safe(x) for k, x in v.items()}
            if v is None or isinstance(v, (str, int, float, bool)):
                return v
            if isinstance(v, Expr):
                return safe(v.to_data())
            return str(v)

        g = self.query_graph
        return {
            "nodes": [
                {
                    "id": n.id,
                    "rdf_class": (n.constraints or {}).get("rdf_class"),
                    "alias": n.alias,
                    "constraints": safe(dict(n.constraints or {})),
                }
                for n in g.nodes.values()
            ],
            "edges": [
                {
                    "source_id": e.source_id,
                    "target_id": e.target_id,
                    "hops": e.hops,
                    "predicates": list(e.predicates) if e.predicates else None,
                    "direction": e.direction,
                    "patterns": safe(e.patterns) if e.patterns else None,
                    "nearest": e.nearest,
                    "relation": safe(e.relation) if e.relation else None,
                    "relation_name": e.relation_name,
                    "own_cp_class": e.own_cp_class,
                }
                for e in g.edges
            ],
            "aliases": dict(g.aliases),
            "aliases_reverse": dict(g.aliases_reverse),
            "current_pointer": g.current_pointer,
            "selects": safe(g.selects),
            "casts": [{"node": c[0], "attr": c[1], "type": str(getattr(c[2], "__name__", c[2])),
                       "strict": c[3]} for c in g.casts],
            "data_nodes": [
                {
                    "id": nid,
                    "alias": g.aliases_reverse.get(nid, f"v{nid}"),
                    "filters": safe(dict(info.filters or {})),
                    "exprs": safe(list(info.exprs or ())),
                    "refs": list(info.refs) if info.refs is not None else None,
                }
                for nid, info in g.data_nodes.items()
            ],
        }

    def resolved_nodes(
        self,
        *,
        alias: Optional[str] = None,
        only_data_nodes: bool = False,
        include_dependencies: bool = True,
    ) -> List[str]:
        """URIs the pattern currently matches (all nodes, one alias, or data nodes only)."""
        res = self.execute(include_dependencies=include_dependencies)
        cols = res.get("columns", [])
        rows = res.get("rows", [])

        if alias is not None:
            nid = self.query_graph.resolve_alias(alias)
            if nid is None:
                raise ValueError("resolved_nodes: alias not found")
            target_cols = [f"v{nid}"]
        else:
            node_ids = self.query_graph.data_nodes.keys() if only_data_nodes else self.query_graph.nodes.keys()
            target_cols = [f"v{nid}" for nid in node_ids]

        col_indices = [i for i, c in enumerate(cols) if c in target_cols]
        uris: set = set()
        for row in rows:
            for i in col_indices:
                if i >= len(row):
                    continue
                val = row[i]
                if val is not None and _is_uri(str(val)):
                    uris.add(str(val))
        return sorted(uris)

    def metadata(
        self,
        *,
        include_internals: bool = False,
        include_dependencies: bool = True,
        drop_empty_cols: bool = False,
    ) -> pl.DataFrame:
        """Return the pattern matches as a polars table with alias column names.

        Node columns hold CURIEs. Attribute columns are typed from the
        datatype each value carries in the graph: an integer is ``Int64``,
        a date ``Date``, a boolean ``Boolean``, a plain string ``String``.
        A column mixing integers and floats is ``Float64``; any other
        mixture is ``String``. A server that sends no datatypes (older
        servers, test doubles) yields string columns, as before.

        A list attribute (``tags`` written as a list) is one ``pl.List``
        cell per node, elements in the order they were written; a node that
        holds a scalar under the same key gets a one-element list, a node
        without the key ``null``. ``tags[0]`` and ``"tags.0"`` address one
        element and stay scalar columns. A built-in with several values
        (``medium``) keeps one row per value.

        The internal SPARQL columns driving ``data()`` (``ext<nid>``,
        ``unit<nid>``, ``extunit<nid>``) are hidden unless
        ``include_internals=True``.

        ``drop_empty_cols=True`` leaves out columns that are null on every
        row; the result then has fewer columns than ``schema()`` lists. An
        empty result keeps all its columns.
        """
        cache_key = f"metadata_table:{include_internals}:{include_dependencies}"
        if self.cache.get(cache_key) is None:
            res = self.execute(include_dependencies=include_dependencies)
            cols = res.get("columns", [])
            rows = res.get("rows", [])
            # a server that sends no datatypes leaves every cell unknown, and
            # a URI-looking string is then taken for a node; one that does
            # marks nodes "iri", so a literal that looks like a URI stays text
            typed = bool(res.get("datatypes"))
            datatypes = result_datatypes(res)
            # list attributes: value column -> column holding each element's predicate
            registry = self.registry
            selects = list(self.query_graph.selects)
            leaf_selects, group_selects = self._expanded_selects()
            list_cols: Dict[str, str] = {}
            for nid, name, _ in leaf_selects:
                if name in registry and is_list_attr(registry[name]):
                    list_cols[attr_var(nid, name)[1:]] = attr_var(nid, name, pred=True)[1:]
            keep_idx = [
                i for i, c in enumerate(cols)
                if include_internals or not (isinstance(c, str) and (
                    c.startswith("ext") or c.startswith("unit") or c.startswith("attrp")))
            ]
            cols_w_alias = [self._col_name_to_alias(cols[i]) for i in keep_idx]

            compacted: Dict[str, str] = {}   # one compactor call per distinct URI

            def cell(value: Any, datatype: Optional[str]) -> Any:
                # a node, or a cell whose kind is unknown and looks like one
                if value is None:
                    return None
                if datatype == IRI or (not typed and isinstance(value, str) and _is_uri(value)):
                    uri = str(value)
                    if uri not in compacted:
                        compacted[uri] = self._compact_uri_safe(uri)
                    return compacted[uri]
                return value

            parsed: Dict[str, list] = {}
            for name, i in zip(cols_w_alias, keep_idx):
                parsed[name] = [parse_cell(cell(r[i], d[i]), None if d[i] == IRI else d[i])
                                for r, d in zip(rows, datatypes)]
            list_names = {self._col_name_to_alias(c): p for c, p in list_cols.items() if c in cols}
            scalar_names = [n for n in cols_w_alias if n not in list_names]
            if list_names and rows:
                # one row per combination of the scalar columns; every list
                # column collects its elements by index across the rows that
                # combination produced (a row carries one element of one
                # list, the other list columns null; lists of different
                # nodes still multiply, and the index map undoes that)
                groups: Dict[tuple, Dict[str, dict]] = {}
                pred_idx = {n: cols.index(p) if p in cols else None for n, p in list_names.items()}
                for r_i, r in enumerate(rows):
                    key = tuple(parsed[n][r_i] for n in scalar_names)
                    bucket = groups.setdefault(key, {n: {} for n in list_names})
                    for n, pi in pred_idx.items():
                        v = parsed[n][r_i]
                        if v is None:
                            continue
                        pred = r[pi] if pi is not None else None
                        bucket[n][list_index(pred) if pred else (r_i,)] = v
                keys = list(groups)
                parsed = {n: [k[j] for k in keys] for j, n in enumerate(scalar_names)}
                for n in list_names:
                    parsed[n] = [
                        [groups[k][n][ix] for ix in sorted(groups[k][n])] or None for k in keys
                    ]
            known: Dict[str, Optional[pl.DataType]] = {}   # column -> dtype the graph implies
            for nid, lname, _ in leaf_selects:
                if lname in registry:
                    alias = self.query_graph.aliases_reverse.get(nid, f"v{nid}")
                    known[f"{alias}.{lname}"] = dtype_for_datatypes(registry[lname].datatypes)

            def dtype_of(name: str, values: list) -> pl.DataType:
                # a column with no value at all takes the type the graph holds
                # for the attribute (schema() says the same), String otherwise
                if all(v is None for v in values) and known.get(name) is not None:
                    return known[name]
                return column_dtype(values)

            columns: Dict[str, pl.Series] = {}
            for name in cols_w_alias:
                if name in list_names:
                    elements = [v for lst in parsed[name] if lst for v in lst]
                    inner = dtype_of(name, elements)
                    lists = [None if lst is None else coerce(lst, inner) for lst in parsed[name]]
                    # polars has no List(Object): mixed element kinds make the
                    # column Object, each cell a Python list
                    columns[name] = (pl.Series(name, lists, dtype=pl.Object) if inner == pl.Object
                                     else pl.Series(name, lists, dtype=pl.List(inner)))
                else:
                    dtype = dtype_of(name, parsed[name])
                    columns[name] = pl.Series(name, coerce(parsed[name], dtype), dtype=dtype)
            # parent keys: fold the child columns into one struct column,
            # keeping a child only when it was also included on its own
            explicit = {(nid, name) for nid, name, _ in selects}
            for nid, gname, children in group_selects:
                alias = self.query_graph.aliases_reverse.get(nid, f"v{nid}")
                prefix = f"{alias}.{gname}."
                members = {n[len(prefix):]: columns[n] for n in list(columns) if n.startswith(prefix)}
                if not members:
                    continue
                struct_name = f"{alias}.{gname}"
                first = min(list(columns).index(f"{prefix}{k}") for k in members)
                # the same key as a plain value on other nodes: the column
                # holds a dict or that value per row, so it is Object
                scalar = columns.pop(struct_name, None)
                columns[struct_name] = _struct_series(struct_name, members, scalar=scalar)
                for rel in members:
                    if (nid, f"{gname}.{rel}") not in explicit:
                        del columns[f"{prefix}{rel}"]
                # put the struct where its first child was
                order = list(columns)
                order.remove(struct_name)
                order.insert(min(first, len(order)), struct_name)
                columns = {n: columns[n] for n in order}
            # casts asked for with include(type=...)
            for nid, name, type_, strict in self.query_graph.casts:
                alias = self.query_graph.aliases_reverse.get(nid, f"v{nid}")
                col = f"{alias}.{name}"
                if col not in columns:
                    continue
                values = columns[col].to_list()
                if columns[col].dtype == pl.Struct:
                    values = [None if v is None else dict(v) for v in values]
                cast, target = cast_values(values, type_, strict=strict,
                                           labels=columns[alias].to_list() if alias in columns else None,
                                           column=name)
                if target == "struct":
                    keys = sorted({k for v in cast if isinstance(v, dict) for k in v})
                    members = {}
                    for k in keys:
                        vals = [v.get(k) if isinstance(v, dict) else None for v in cast]
                        kdtype = column_dtype(vals)
                        members[k] = pl.Series(k, coerce(vals, kdtype), dtype=kdtype)
                    columns[col] = (_struct_series(col, members) if members
                                    else pl.Series(col, [None] * len(cast), dtype=pl.Null))
                else:
                    has_lists = any(isinstance(v, list) for v in cast)
                    dtype = column_dtype([e for v in cast if v for e in v] if has_lists else cast)
                    if target == "object":
                        dtype = pl.Object
                    elif has_lists:
                        dtype = pl.List(dtype)
                    columns[col] = pl.Series(col, cast, dtype=dtype)
            pl_table = pl.DataFrame(columns) if columns else pl.DataFrame()
            # point labels: drop all-null ``*.label`` columns and show the
            # rest right after their node's column
            keep: list[str] = []
            for c in pl_table.columns:
                if c.endswith(".label") and c.removesuffix(".label") in pl_table.columns:
                    continue
                keep.append(c)
                lbl = f"{c}.label"
                if lbl in pl_table.columns and pl_table[lbl].is_not_null().any():
                    keep.append(lbl)
            pl_table = pl_table.select(keep)
            if not list_names and not group_selects and pl.Object not in pl_table.dtypes:
                pl_table = pl_table.unique(maintain_order=True)
            self.cache[cache_key] = pl_table
        df = self.cache[cache_key]
        if drop_empty_cols and df.height:
            return df.select([c for c in df.columns if df[c].null_count() < df.height])
        return df

    def data(
        self,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
        order: str = "asc",
        include_dependencies: bool = True,
        cast_value: str | None = None,
        value_mode: str = "default",
        view: str | None = None,
    ) -> "DataObject":
        """Return a lazy DataObject for the matched measurements.

        ``view`` selects "canonical" or "raw", overriding ``view()``. By
        default normal discovery reads the final replacement; transform/ref
        filters read that stage.
        """
        from acquirium.Client.data_object import DataObject
        return DataObject._from_query(
            self,
            start=start,
            end=end,
            limit=limit,
            order=order,
            include_dependencies=include_dependencies,
            cast_value=cast_value,
            value_mode=value_mode,
            view=view if view is not None else self.selected_view,
        )

    def dataframe(
        self,
        shape: str = "wide",
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
        order: str = "asc",
        include_dependencies: bool = True,
        cast_value: str | None = None,
        value_mode: str = "default",
        view: str | None = None,
        include_stream: bool = False,
        compact: bool = True,
    ) -> pl.DataFrame:
        """Fetch the matched streams' values as one polars frame.

        The shared parameters (``shape``, ``start``, ``end``, ``limit``,
        ``order``, ``include_stream``, ``compact``) and their defaults mirror
        :meth:`DataObject.dataframe`, so ``q.dataframe(...)`` equals
        ``q.data(...).dataframe(...)``. Here the window bounds the fetch
        itself; on a DataObject they filter the already-fetched data. Only
        the fetch/parse-time keywords (``include_dependencies``,
        ``cast_value``, ``value_mode``) have no DataObject counterpart —
        they are fixed at ``data()`` time.
        """
        return self.data(
            start=start,
            end=end,
            limit=limit,
            order=order,
            include_dependencies=include_dependencies,
            cast_value=cast_value,
            value_mode=value_mode,
            view=view,
        ).dataframe(shape=shape, include_stream=include_stream, compact=compact)

    # ---------- display helpers ----------

    def summary(self) -> str:
        """One line per node of the pattern. Does not contact the server."""
        graph = self.query_graph
        if not graph.nodes:
            return "Query (empty)"
        incoming = {edge.target_id: edge for edge in graph.edges}
        lines = ["Query"]
        for node in graph.nodes.values():
            data = graph.data_nodes.get(node.id)
            parts = ["measurement" if node.constraints.get("is_data_node")
                     else "property" if node.constraints.get("is_property_node") else "entity"]
            if node.constraints.get("has_stream") is not None:
                parts.append("with a stream" if node.constraints["has_stream"] else "without a stream")
            if node.constraints.get("rdf_class"):
                parts.append(_local_name(node.constraints["rdf_class"]))
            if node.constraints.get("instance_uri"):
                parts.append(f"uri={_local_name(node.constraints['instance_uri'])}")
            edge = incoming.get(node.id)
            if edge is not None:
                source = graph.aliases_reverse.get(edge.source_id, edge.source_id)
                if edge.direction:
                    parts.append(f"{edge.direction} of {source}")
                elif node.constraints.get("is_data_node") or node.constraints.get("is_property_node"):
                    parts.append(f"of {source}")
                else:
                    parts.append(f"related to {source}")
            filters = {**node.constraints.get("attrs", {}), **(data.filters if data else {})}
            parts.extend(f"{key}={_local_name(value)}" for key, value in filters.items())
            conditions = len(node.constraints.get("exprs", ())) + (len(data.exprs) if data else 0)
            if conditions:
                parts.append(f"{conditions} where condition{'s' if conditions > 1 else ''}")
            if data is not None and data.refs is not None:
                parts.append(f"{len(data.refs)} stream{'s' if len(data.refs) != 1 else ''} given")
            lines.append(f"  {node.alias if node.alias is not None else node.id}: {', '.join(parts)}")
        return "\n".join(lines)

    def _preview(self, rows: int = 5) -> "tuple[pl.DataFrame | None, str]":
        """The first matches and a line describing them; ``(None, note)`` when
        there is nothing to run or the server call fails."""
        if not self.query_graph.nodes or self.client is None:
            return None, ""
        try:
            matches = self.metadata()
        except Exception as error:
            return None, f"(preview unavailable: {type(error).__name__})"
        total = len(matches)
        if total > rows:
            return matches.head(rows), f"{total} matches, first {rows}:"
        if not total:
            return matches, "0 matches"
        return matches, f"{total} match{'' if total == 1 else 'es'}:"

    def __repr__(self) -> str:
        return self.summary()

    def __str__(self) -> str:
        """The summary and the first five matches. Runs the query (cached)."""
        matches, note = self._preview()
        text = self.summary()
        if note:
            text += f"\n{note}"
        if matches is not None and len(matches):
            with pl.Config(tbl_hide_dataframe_shape=True):
                text += f"\n{matches}"
        return text

    def _repr_html_(self) -> str:
        """Notebook display: the summary and the first five matches."""
        import html

        matches, note = self._preview()
        text = self.summary() + (f"\n{note}" if note else "")
        out = f"<pre>{html.escape(text)}</pre>"
        if matches is not None and len(matches):
            with pl.Config(tbl_hide_dataframe_shape=True):
                out += matches._repr_html_()
        return out

    def metadata_objects(self, *, include_dependencies: bool = True) -> List[Dict[str, Any]]:
        """The pattern matches as Python dicts, attributes in the shape they were saved.

        One dict per row of :meth:`metadata` (a node can appear in several
        rows when the pattern joins it to several others). Each node alias
        maps to a dict holding the node's id under ``"id"`` (the id saved
        on it, else its URI; see the ``id`` attribute), its label under
        ``"label"`` when it has one, and every included attribute as
        ``insert_metadata`` was given it: a dict stays a dict, a list a list
        in written order, whatever its elements are. A list of dicts comes
        back as a list of dicts, a nested list as a nested list, and a plain
        value stays plain even when another node holds a list under the
        same key::

            [{"pump": {"id": "urn:dpr#backwash-dosing-pump",
                       "product_info": {"manufacturer": "Grundfos", "year": 2019},
                       "items": [{"name": "A"}, {"name": "B", "count": 2}]}}]

        Values are typed as in the frame: ``int``, ``date``, ``bool``. A URI
        value stays a full URI, like the id; only the table compacts to
        CURIEs. A cast asked for with ``include(type=...)`` applies to the
        value under its key, element by element for a list. Each object holds only what was saved on that
        node: a key it lacks is left out, including the struct fields other
        nodes introduced (``{"mode": "baseline"}``, not ``{"duration": None,
        "mode": "baseline"}``). The table from :meth:`metadata` keeps its
        shared schema, lists and all. Complete user documents preserve null
        positions, empty containers, and arbitrary namespaced JSON keys.
        """
        # every object carries its id: the saved one, else the node's URI
        q = self
        for nid, node in self.query_graph.nodes.items():
            if not (node.constraints or {}).get("dropped"):
                q = q.include("id", of=self.query_graph.aliases_reverse.get(nid, f"v{nid}"))
        res = q.execute(include_dependencies=include_dependencies)
        cols = [str(c) for c in res.get("columns", [])]
        rows = res.get("rows", [])
        datatypes = result_datatypes(res)
        g = q.query_graph
        registry = q.registry
        index = {c: i for i, c in enumerate(cols)}

        nodes: List[tuple] = []     # (alias, column index)
        labels: List[tuple] = []
        for nid in g.nodes:
            alias = g.aliases_reverse.get(nid, f"v{nid}")
            if f"v{nid}" in index:
                nodes.append((alias, index[f"v{nid}"]))
            if f"lbl{nid}" in index:
                labels.append((alias, index[f"lbl{nid}"]))
        # every attribute value column once: (alias, name, value index,
        # index of the column naming the element's predicate for a list)
        leaves: Dict[int, tuple] = {}
        for nid, name, _ in q._expanded_selects()[0]:
            var = attr_var(nid, name)[1:]
            if var not in index or index[var] in leaves:
                continue
            pred_col = (index.get(attr_var(nid, name, pred=True)[1:])
                        if name in registry and is_list_attr(registry[name]) else None)
            leaves[index[var]] = (g.aliases_reverse.get(nid, f"v{nid}"), name, index[var], pred_col)
        from acquirium.Metadata import read_documents, select_document, drop_document_path
        from acquirium.Client.explore.attributes import REGISTRY
        subjects = {str(row[i]) for row in rows for _, i in nodes if row[i] is not None}
        documents = read_documents(self.client, subjects, include_dependencies=include_dependencies) if subjects else {}
        node_indices = dict(nodes)
        list_cols = {vi for _, _, vi, pi in leaves.values() if pi is not None}
        key_cols = [i for i, c in enumerate(cols)
                    if i not in list_cols and not c.startswith(("ext", "unit", "attrp"))]
        user_columns = {vi: (alias, name.split(".", 1)[0])
                        for alias, name, vi, _ in leaves.values()
                        if name.split(".", 1)[0] not in REGISTRY}

        def saved(row, alias, root):
            subject = row[node_indices[alias]]
            return subject is not None and root in documents.get(str(subject), {})

        def group_key(row):
            # Document projections can produce several SQL/SPARQL rows for one
            # user value. Only pattern matches and unsaved attributes group it.
            return tuple(None if i in user_columns and saved(row, *user_columns[i]) else row[i]
                         for i in key_cols)

        def value_of(raw: Any, datatype: Optional[str]) -> Any:
            return str(raw) if datatype == IRI else parse_cell(raw, datatype)

        groups: Dict[tuple, Dict[str, Any]] = {}
        node_subjects = {}
        for r, d in zip(rows, datatypes):
            key = group_key(r)
            record = groups.get(key)
            if record is None:
                record = groups[key] = {}
                node_subjects[key] = {alias: str(r[i]) for alias, i in nodes if r[i] is not None}
                for alias, i in nodes:
                    if r[i] is not None:
                        record.setdefault(alias, {})["id"] = str(r[i])
                for alias, i in labels:
                    if r[i] is not None:
                        record.setdefault(alias, {})["label"] = r[i]
            for alias, name, vi, pi in leaves.values():
                if r[vi] is None or (vi in user_columns and saved(r, *user_columns[vi])):
                    continue
                # Isolated fallback for raw RDF and fields without documents.
                pred = str(r[pi]) if pi is not None and r[pi] is not None else ""
                path = pred[len(ATTR_NS):] if pred.startswith(ATTR_NS) else name
                _place(record.setdefault(alias, {}), path.split("."),
                       value_of(r[vi], d[vi] if vi < len(d) else None))
        out = []
        for key, projected in groups.items():
            record = {alias: _lists(obj) for alias, obj in projected.items()}
            for nid in g.nodes:
                alias = g.aliases_reverse.get(nid, f"v{nid}")
                if alias not in record or alias not in node_subjects[key]:
                    continue
                doc = documents.get(node_subjects[key][alias], {})
                selected = [name for snid, name, _ in g.selects if snid == nid]
                if nid in g.object_all:
                    selected += [name for name in doc if name not in REGISTRY]
                selected = [name for name in selected if name.split(".", 1)[0] not in REGISTRY]
                record[alias].update(select_document(doc, selected))
                for snid, name in g.object_excluded:
                    if snid == nid:
                        drop_document_path(record[alias], name.split("."))
            out.append(record)

        for nid, name, type_, strict in g.casts:
            alias = g.aliases_reverse.get(nid, f"v{nid}")
            for record in out:
                obj = record.get(alias)
                if obj is None:
                    continue
                record[alias] = _cast_at(obj, name.split("."), lambda v, obj=obj: cast_values(
                    [v], type_, strict=strict, labels=[obj.get("id")], column=name)[0][0])
        return out

    def _expanded_selects(self) -> tuple:
        """``(leaf_selects, group_selects)``: the query's selects with every
        parent key replaced by its child leaves, and the parent keys listed
        as ``(nid, name, [children])`` so ``metadata()`` can fold them back.
        Cached on the query: every column lookup needs it."""
        cached = self.cache.get("_expanded_selects")
        if cached is not None:
            return cached
        registry = self.registry
        leaves: List[tuple] = []
        groups: List[tuple] = []
        for nid, name, req in self.query_graph.selects:
            if registry.is_group(name):
                children = [a.name for a in registry.children(name)]
                groups.append((nid, name, children))
                if name in registry:          # a plain value on some nodes as well
                    leaves.append((nid, name, req))
                leaves.extend((nid, c, req) for c in children)
            else:
                leaves.append((nid, name, req))
        self.cache["_expanded_selects"] = (leaves, groups)
        return leaves, groups

    def _attr_var_names(self) -> Dict[str, str]:
        """Projected attribute variable (without ``?``) -> the attribute path
        it encodes, for every leaf select. A user attribute's variable is an
        encoding of its path, so the column name maps back through this."""
        names = self.cache.get("_attr_var_names")
        if names is None:
            names = self.cache["_attr_var_names"] = {
                attr_var(nid, name)[1:]: name for nid, name, _ in self._expanded_selects()[0]}
        return names

    def _col_name_to_alias(self, col_name: str) -> str:
        """Translate a compiled SPARQL variable into its public result column."""
        if col_name.startswith("attr"):
            head, _, attr_name = col_name[4:].partition("_")
            try:
                node_id = int(head)
            except ValueError:
                return col_name
            base_alias = self.query_graph.aliases_reverse.get(node_id, f"v{node_id}")
            return f"{base_alias}.{self._attr_var_names().get(col_name, attr_name)}"
        if col_name.startswith("lbl"):
            try:
                node_id = int(col_name[3:])
            except ValueError:
                return col_name
            base_alias = self.query_graph.aliases_reverse.get(node_id, f"v{node_id}")
            return f"{base_alias}.label"
        for prefix, suffix in (("extsrc", "_source"), ("extname", "_stream_name")):
            if col_name.startswith(prefix):
                try:
                    node_id = int(col_name[len(prefix):])
                except ValueError:
                    return col_name
                base_alias = self.query_graph.aliases_reverse.get(node_id, col_name)
                return f"{base_alias}{suffix}"
        if col_name.startswith("ext"):
            try:
                node_id = int(col_name[3:])
            except ValueError:
                return col_name
            base_alias = self.query_graph.aliases_reverse.get(node_id, col_name)
            return f"{base_alias}_ref"
        if not col_name.startswith("v"):
            return col_name
        try:
            node_id = int(col_name[1:])
        except ValueError:
            return col_name
        return self.query_graph.aliases_reverse.get(node_id, col_name)

    def _compact_uri_safe(self, uri: str) -> str:
        try:
            return self.client.compact_uri(uri)
        except Exception:
            return str(uri)


def _property(self, *, frm: Optional[str] = None, alias: Optional[str] = None,
              has_stream: Optional[bool] = None, include_connection_points: bool = True,
              uri: "str | URIRef | None" = None, **attrs: Any) -> "Query":
    """Add a property node to the pattern and point at it.

    A property is one measured quantity of the plant, whether or not a
    stream holds its data. On an **empty query** this is the root form,
    every property the graph knows (default alias ``"property"``)::

        aq.query().property()                    # every property
        aq.query().property(has_stream=False)    # the ones without a stream

    After an entity it selects the properties of that entity, on the
    entity itself and on its connection points (pass
    ``include_connection_points=False`` for the entity's own only)::

        aq.query().entity("Pump").property(has_stream=False)

    ``has_stream=True`` keeps the properties a stream is connected to,
    ``False`` the ones without, ``None`` (default) both. ``uri`` pins one
    property; extra keyword arguments are attribute filters, same as
    ``where()``. A property node carries no data; use ``measurement()``
    to read streams.
    """
    from acquirium.Client.explore.relations import reverse_chains

    if has_stream is not None and not isinstance(has_stream, bool):
        raise ValueError(f"property: has_stream must be True, False or None, got {has_stream!r}")
    g = self.query_graph
    instance_uri = self._normalize_instance_uri(uri)
    constraints: Dict[str, Any] = {"is_property_node": True}
    if has_stream is not None:
        constraints["has_stream"] = has_stream
    new_id = self._next_id()
    if frm is None and not g.nodes:
        if alias is not None:
            self._require_free_alias(g, alias, verb="property")
        g = g.with_node(QueryNode(id=new_id, alias=alias if alias is not None else "property",
                                  constraints=constraints))
    else:
        src_id = self._source_id(frm, verb="property")
        if src_id in g.data_nodes:
            raise ValueError("property: the source node is a measurement; start from an entity")
        a = (self._require_free_alias(g, alias, verb="property") if alias is not None
             else self._unique_alias(g, f"{self._src_alias(src_id)}_property"))
        chains = reverse_chains(RELATIONS["entity"])
        if not include_connection_points:
            chains = tuple(c for c in chains
                           if not any(p.lstrip("^") == str(S223.hasConnectionPoint) for p, _ in c))
        g = g.with_node(QueryNode(id=new_id, alias=a, constraints=constraints))
        g = g.with_edge(QueryEdge(source_id=src_id, target_id=new_id, hops=1,
                                  relation=chains, relation_name="property"),
                        new_pointer=new_id)
    g = self._pin_uri(g, [new_id], instance_uri)
    if attrs:
        g = self._apply_attrs(g, [new_id], self._resolve_attr_values(attrs))
    return self._with_graph(g)


# Assigned here, not defined in the class body, where the name would shadow
# the ``property`` builtin for every decorator after it.
Query.property = _property


def _local_name(value: Any) -> str:
    """The part of a URI after its last ``#`` or ``/``; other values as text."""
    text = str(value)
    if _is_uri(text):
        return text.rstrip("#/").replace("#", "/").rsplit("/", 1)[-1] or text
    return text


def _place(target: Dict[str, Any], segments: List[str], value: Any) -> None:
    """Set ``value`` at the exact leaf path ``segments`` inside ``target``.

    A digit segment is a list position: that level is built as a dict keyed
    by position and :func:`_lists` turns it into a list. A path that runs
    into a plain value (``unit.raw`` under the built-in ``unit``) keeps the
    leaf under its dotted name at that level, and a plain value arriving
    where leaves were nested first moves those leaves to their dotted names
    beside it, so nothing is lost."""
    node = target
    for i, seg in enumerate(segments[:-1]):
        key = int(seg) if seg.isdigit() else seg
        nxt = node.get(key)
        if nxt is None:
            nxt = node[key] = {}
        elif not isinstance(nxt, dict):
            node[".".join(segments[i:])] = value
            return
        node = nxt
    last = segments[-1]
    key = int(last) if last.isdigit() else last
    current = node.get(key)
    if isinstance(current, dict):
        for k, v in current.items():
            node[f"{key}.{k}"] = v
    node[key] = value


def _lists(value: Any) -> Any:
    """Turn every position-keyed dict :func:`_place` built into a list, in
    position order, at any depth."""
    if isinstance(value, dict):
        if value and all(isinstance(k, int) for k in value):
            return [_lists(value[k]) for k in sorted(value)]
        return {k: _lists(v) for k, v in value.items()}
    return value


def _cast_at(value: Any, segments: List[str], cast: Any) -> Any:
    """``value`` with ``cast`` applied to what sits under ``segments``; a
    list on the way applies it to every element."""
    if not segments:
        return cast(value)
    if isinstance(value, list):
        if segments[0].isdigit():
            result = list(value)
            index = int(segments[0])
            if index < len(result):
                result[index] = _cast_at(result[index], segments[1:], cast)
            return result
        return [_cast_at(e, segments, cast) for e in value]
    if isinstance(value, dict) and segments[0] in value:
        out = dict(value)
        out[segments[0]] = _cast_at(value[segments[0]], segments[1:], cast)
        return out
    return value


def _path_tree(leaves: Dict[str, Any]) -> Dict[str, Any]:
    """Nest ``{"year": a, "limits.max": b}`` into ``{"limits": {"max": b},
    "year": a}``, keys sorted by name like ``Registry.children``."""
    tree: Dict[str, Any] = {}
    for rel, leaf in sorted(leaves.items()):
        node = tree
        parts = rel.split(".")
        for part in parts[:-1]:
            node = node.setdefault(part, {})
        node[parts[-1]] = leaf
    return tree


def _cast_dtype(dtype: pl.DataType, type_: Any) -> pl.DataType:
    """The dtype a column of ``dtype`` takes under ``include(type=type_)``:
    a list is cast element-wise, ``struct`` keeps a struct (else Object)."""
    target = normalize_type(type_)
    if target == "struct":
        return dtype if isinstance(dtype, pl.Struct) else pl.Object
    scalar = CAST_DTYPES[target]
    if target in ("string", "object") or not isinstance(dtype, pl.List):
        return scalar
    return pl.List(scalar)


def _struct_series(name: str, members: Dict[str, pl.Series], *,
                   scalar: Optional[pl.Series] = None) -> pl.Series:
    """One struct column from child columns keyed by their path under the
    parent (``"year"``, ``"limits.max"``); nested paths nest the struct. A
    row with every member null is a null struct.

    When a member is itself ``Object`` (mixed element kinds), or ``scalar``
    holds the same key as a plain value on other nodes, no struct dtype
    fits: the column is ``Object`` and each cell is a dict or that value."""
    tree = _path_tree(members)

    def dtype_of(sub: Any) -> pl.DataType:
        if isinstance(sub, pl.Series):
            return sub.dtype
        return pl.Struct([pl.Field(k, dtype_of(v)) for k, v in sub.items()])

    def value_of(sub: Any, i: int) -> Any:
        if isinstance(sub, pl.Series):
            return sub[i]
        out = {k: value_of(v, i) for k, v in sub.items()}
        return None if all(v is None for v in out.values()) else out

    height = next(iter(members.values())).len()
    rows = [value_of(tree, i) for i in range(height)]
    mixed = scalar is not None or any(s.dtype == pl.Object for s in members.values())
    if mixed:
        if scalar is not None:
            rows = [r if r is not None else scalar[i] for i, r in enumerate(rows)]
        return pl.Series(name, rows, dtype=pl.Object)
    return pl.Series(name, rows, dtype=dtype_of(tree))


# Append the attribute registry (single source of truth) to every method
# that accepts attributes, so help(Query.where) etc. always list the current set.
for _fn in (Query.entity, Query.related, Query.measurement, Query.context, Query.where, Query.include, Query.drop,
            Query.with_columns, Query.options, Query.facets):
    _fn.__doc__ = (_fn.__doc__ or "") + "\n" + attributes_doc(indent=8) + "\n"
del _fn

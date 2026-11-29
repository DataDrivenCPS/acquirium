"""App declarations: ``aq.App`` derives measurements, ``aq.Canonical`` cleans one.

Both are written against the query DSL and compile, on the client, to the
server's ``acquirium.apps.Declaration`` form. Compilation freezes each input
query as SPARQL and records which result columns hold the stream, the group,
the units, and each query alias. The server runs those queries again whenever
the graph changes, so new matching equipment joins the app.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any, Callable, Mapping

from acquirium.app_spec import FixedBucket, Pointwise, PythonFunction, Rolling
from acquirium.apps import Declaration, Output, Replacement, Selection, output_query

# The single port of every canonical.
CANONICAL_PORT = "canonical"


class _All:
    """The group of an app that makes one call over everything its inputs match."""

    def __repr__(self):
        return "aq.ALL"

    def __reduce__(self):
        return "ALL"


ALL = _All()

_WINDOWS = (Pointwise, FixedBucket, Rolling)


def _query_type():
    from acquirium.Client.explore.core import Query
    return Query


def _measurement(query, what):
    """The query's one measurement node, or a ValueError naming the problem."""
    graph = query.query_graph
    dropped = {nid for nid, node in graph.nodes.items() if (node.constraints or {}).get("dropped")}
    # A measurement another one is chained from (an app output grouped by
    # its point) anchors the query; the input is the measurement it leads to.
    anchors = {edge.source_id for edge in graph.edges
               if edge.source_id in graph.data_nodes and edge.target_id in graph.data_nodes}
    nodes = [nid for nid in graph.data_nodes if nid not in dropped | anchors]
    if len(nodes) != 1:
        found = ", ".join(repr(graph.aliases_reverse[nid]) for nid in nodes) or "none"
        raise ValueError(f"{what} must have exactly one measurement; it has {found}")
    if any(edge.nearest for edge in graph.edges):
        raise ValueError(
            f"{what} uses a nearest directional search, which is resolved when read; "
            "pass nearest=False to measurement()"
        )
    return nodes[0], dropped


def _apps_named(query):
    """The apps a query's measurements name with ``app=``; they deploy first."""
    names = set()
    for info in query.query_graph.data_nodes.values():
        value = info.filters.get("app")
        if isinstance(value, str):
            names.add(value)
        elif isinstance(value, (list, tuple, set, frozenset)):
            names.update(item for item in value if isinstance(item, str))
    return names


def _selection(query, what, *, group, exclude_app, target_unit=None):
    """Compile one input query. ``group`` is an alias, ``ALL``, or None for the measurement."""
    if not isinstance(query, _query_type()):
        raise TypeError(f"{what} must be a query such as client.query().measurement(...)")
    graph = query.query_graph
    node, dropped = _measurement(query, what)
    if group is ALL:
        column = None
    else:
        group_node = node if group is None else graph.resolve_alias(group)
        if group_node is None or group_node in dropped:
            aliases = ", ".join(repr(alias) for nid, alias in graph.aliases_reverse.items()
                                if nid not in dropped)
            raise ValueError(f"{what} has no alias {group!r}; its aliases are {aliases}")
        column = f"v{group_node}"
    view = query.selected_view
    exact = bool(_apps_named(query) or graph.data_nodes[node].refs is not None
                 or "instance_uri" in (graph.nodes[node].constraints or {}))
    return Selection(
        query.to_sparql(),
        stream=f"ext{node}",
        group=column,
        unit=f"extunit{node}",
        point_unit=f"unit{node}",
        aliases=tuple((alias, f"v{nid}") for nid, alias in sorted(graph.aliases_reverse.items())
                      if nid not in dropped),
        target_unit=target_unit,
        exclude_app=exclude_app,
        # A query that names an app or a stream reads exactly that stage, as
        # a read of it does; otherwise the chain's canonical stage.
        view=view if view is not None else ("stored" if exact else None),
        depends_on=tuple(sorted(_apps_named(query))),
    )


def _check_common(name, function, window, parameters, group_parameters):
    if not isinstance(window, _WINDOWS):
        raise TypeError(f"{name}: window= must be aq.Pointwise(), aq.FixedBucket(...) or aq.Rolling(...)")
    if not callable(function):
        raise TypeError(f"{name}: function= takes a Python function")
    if not isinstance(parameters, Mapping) or not isinstance(group_parameters, Mapping):
        raise TypeError(f"{name}: parameters= maps names to values, and group_parameters= maps groups to those")


@dataclass(frozen=True, kw_only=True)
class App:
    """Derive new measurements from explicit queries, one call per group.

    ``group`` names a query alias, and each match of it gets one call per
    window: an entity alias gives one call per entity, with every row its
    inputs match through it (a rollup when other entities relate to it); the
    measurement alias gives one call per stream; ``aq.ALL`` gives one call
    over everything. Every input query must contain the group alias.

    Outputs attach to the group entity, so a query reaches them from it as
    ``.measurement(app=name, port=port)``. Grouped by measurement, an output
    names its source point as its group instead; grouped by ``aq.ALL`` it
    attaches to nothing and is found from the root query.
    """

    name: str
    group: str | _All
    inputs: Mapping[str, Any]
    outputs: Mapping[str, Output]
    function: Callable
    window: Pointwise | FixedBucket | Rolling
    parameters: Mapping[str, Any] = field(default_factory=dict)
    group_parameters: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    freshness: str = "synchronous"

    def reads(self) -> set[str]:
        """The apps this one's inputs name with ``app=``."""
        return set().union(*(_apps_named(query) for query in self.inputs.values()
                             if isinstance(query, _query_type())))

    def to_dict(self) -> dict:
        """Compile to the server's declaration form."""
        _check_common(self.name, self.function, self.window, self.parameters, self.group_parameters)
        if self.group is not ALL and not (isinstance(self.group, str) and self.group):
            raise TypeError(f"{self.name}: group= names a query alias, or is aq.ALL")
        if not isinstance(self.inputs, Mapping) or not self.inputs:
            raise ValueError(f"{self.name}: inputs= maps input names to queries")
        if not isinstance(self.outputs, Mapping) or not self.outputs:
            raise ValueError(f"{self.name}: outputs= maps port names to aq.Output()")
        if any(not isinstance(spec, Output) for spec in self.outputs.values()):
            raise TypeError(f"{self.name}: each output is an aq.Output()")
        inputs, kinds = {}, set()
        for role, query in self.inputs.items():
            what = f"{self.name}: input {role!r}"
            selection = _selection(query, what, group=self.group, exclude_app=self.name)
            inputs[role] = selection
            if self.group is ALL:
                kinds.add("none")
            else:
                graph = query.query_graph
                kinds.add("point" if graph.resolve_alias(self.group) in graph.data_nodes else "entity")
        if len(kinds) != 1:
            raise ValueError(f"{self.name}: group {self.group!r} is a measurement in some inputs "
                             "and an entity in others")
        function = PythonFunction.from_function(self.function)
        return Declaration(
            self.name, inputs, dict(self.outputs), function, self.window,
            freshness=self.freshness, parameters=dict(self.parameters),
            group_parameters={str(key): dict(value) for key, value in self.group_parameters.items()},
            attach=kinds.pop(),
        ).to_dict()


@dataclass(frozen=True, kw_only=True)
class Canonical:
    """The cleaned, authoritative version of a measurement.

    ``measurement`` is a query with one measurement, and each stream it
    matches gets its own call per window. The function returns the cleaned
    series as a frame with ``time`` and ``value`` (or ``text``). Every other
    reader of that measurement then reads the canonical values, including
    apps whose queries match it, whenever they were deployed. ``unit``
    converts each stream to a compatible unit before the function sees it.

    A later stage passes this object as its ``measurement``: each stage
    reads the one before it, and everyone else reads the last.
    """

    name: str
    measurement: Any
    function: Callable
    window: Pointwise | FixedBucket | Rolling
    parameters: Mapping[str, Any] = field(default_factory=dict)
    group_parameters: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    unit: str | None = None

    def reads(self) -> set[str]:
        """The apps this one reads: the stage before it, or those its query names."""
        if isinstance(self.measurement, Canonical):
            return {self.measurement.name}
        return _apps_named(self.measurement) if isinstance(self.measurement, _query_type()) else set()

    def to_dict(self) -> dict:
        """Compile to the server's declaration form: one replacement port."""
        _check_common(self.name, self.function, self.window, self.parameters, self.group_parameters)
        if self.unit is not None and not (isinstance(self.unit, str) and self.unit):
            raise TypeError(f"{self.name}: unit= names a unit")
        if isinstance(self.measurement, Canonical):
            upstream = self.measurement.name
            selection = Selection(
                output_query(upstream, CANONICAL_PORT), group="group",
                target_unit=self.unit, upstream=upstream, upstream_port=CANONICAL_PORT,
                depends_on=(upstream,),
            )
        else:
            if isinstance(self.measurement, _query_type()) and self.measurement.selected_view:
                raise ValueError(
                    f"{self.name}: a canonical cleans the measurement its query selects and "
                    "takes no view; pass an earlier aq.Canonical as measurement= to chain"
                )
            selection = replace(_selection(self.measurement, f"{self.name}: measurement", group=None,
                                           exclude_app=self.name, target_unit=self.unit), view=None)
        function = PythonFunction.from_function(self.function)
        return Declaration(
            self.name, {"measurement": selection},
            {CANONICAL_PORT: Replacement(of="measurement", unit=self.unit)},
            function, self.window, parameters=dict(self.parameters),
            group_parameters={str(key): dict(value) for key, value in self.group_parameters.items()},
            attach="none",
        ).to_dict()


def deploy_order(declarations):
    """Order declarations so each comes after the apps it reads among them."""
    from graphlib import CycleError, TopologicalSorter

    by_name = {}
    for declaration in declarations:
        if not isinstance(declaration, (App, Canonical)):
            raise TypeError(f"deploy takes aq.App and aq.Canonical declarations, not {type(declaration).__name__}")
        if by_name.setdefault(declaration.name, declaration) is not declaration:
            raise ValueError(f"two declarations are named {declaration.name!r}")
    graph = {name: declaration.reads() & by_name.keys() for name, declaration in by_name.items()}
    try:
        return [by_name[name] for name in TopologicalSorter(graph).static_order()]
    except CycleError as error:
        raise ValueError(f"app dependency cycle: {' -> '.join(error.args[1])}") from error

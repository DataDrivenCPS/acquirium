"""Compile app declarations into complete Escapement plans and keep them current.

Acquirium owns declarations and RDF discovery. Escapement owns validation,
execution, history, publication, and recovery of accepted computation.

A declaration names a calculation class, its input selections, and, for an
app with ``for_each``, a scope selection. Compilation runs every selection
against the graph:

1. The scope selection enumerates the app's instances, one per distinct
   scope URI, whether or not their inputs match anything yet. An app without
   ``for_each`` has one instance, keyed by its name; a canonical has one per
   measurement it matches.
2. Each input row binds a stream to the instance whose scope the row names.
   A row without a scope (a named stream, or any input of an unscoped app)
   binds to every instance.
3. Canonical chains are resolved, so an input that follows canonical reads
   the last stage of each logical measurement (``replacements``).
4. Each instance is checked for readiness: an ordinary input must bind
   exactly one stream and a collection at least one. A waiting or ambiguous
   instance is left out of the plan, and so are instances that read its
   outputs, until the graph resolves the match.

``Apps`` holds the adopted declarations and plan. ``apply`` installs the
whole configured set, as ``acquirium reload`` does; ``refresh`` recompiles
the same set when the graph changes. Both install through one engine
activation, and the adopted state changes only once that plan publishes.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, field
import functools
from graphlib import CycleError, TopologicalSorter
from hashlib import sha256
import json
import logging
from uuid import uuid4
from pathlib import Path
from threading import RLock
from typing import Any, Mapping
from typing import Literal as TypeLiteral

from acquirium.app_spec import (
    FixedBucket, Pointwise, PythonFunction, Rolling, duration, is_simple_name,
)
from escapement import Receipt
from rdflib import Graph, Literal, RDF, RDFS, URIRef

from acquirium import replacements
from acquirium.function_runtime import runtime_manifest
from acquirium.functions import RESERVED_COLUMNS
from acquirium.internals.atomic_file import ContentStore, canonical_json, is_sha256
from acquirium.internals.models import compute_stream_uri, looks_like_uri
from acquirium.Storage.graph_registry import DERIVED_SOURCE_PREFIX
from acquirium.Storage.values import normalize_value_kind
from acquirium.internals.internals_namespaces import (
    ACQUIRIUM_SOURCE_ID,
    ACQUIRIUM_REF_NAME,
    ACQUIRIUM_VALUE_KIND,
    INFERRED_VALUE_KIND,
    HAS_EXTERNAL_REFERENCE,
    HAS_UNIT,
    HAS_QUANTITY_KIND,
    VIRTUAL_POINT,
    PRODUCED_BY,
    OUTPUT_PORT,
    OUTPUT_SCOPE,
    S223,
)


_json = canonical_json


def _digest(value):
    return sha256(_json(value).encode()).hexdigest()


@dataclass(frozen=True)
class Selection:
    """One compiled input or scope query: the SPARQL and the columns that matter.

    ``aq.App`` and ``aq.Canonical`` build these from query-DSL inputs, named
    streams, and upstream outputs. Each result row binds the stream in
    ``stream`` to the instance whose scope URI is in ``scope``; with no
    scope column, the row binds to every instance. ``aliases`` pairs each
    query alias with the column naming the entity or point it matched, and
    ``point`` names the measurement point's column.
    """

    query: str
    stream: str = "stream"
    scope: str | None = None
    unit: str | None = None
    point_unit: str | None = None
    point: str | None = None
    aliases: tuple[tuple[str, str], ...] = ()
    # A canonical's unit: the worker converts each stream's values to it.
    target_unit: str | None = None
    # Never bind this app's own outputs; set to the declaring app.
    exclude_app: str | None = None
    # A direct output reference reads exactly this app's port.
    upstream: str | None = None
    upstream_port: str | None = None
    # Which stage each selected measurement binds: "canonical" (the chain's
    # final stage) or "raw" (its original stream). Unset means canonical,
    # except for a direct output reference, which pins its stage.
    view: str | None = None
    # The apps whose candidate output metadata the query sees beside the
    # plant graph: those its measurements name with app=.
    depends_on: tuple[str, ...] = ()


def output_query(app, port):
    """The query a direct output reference records: one app port, by scope."""
    return f"""
            SELECT * WHERE {{
                ?point <{PRODUCED_BY}> {Literal(app).n3()} ;
                       <{OUTPUT_PORT}> {Literal(port).n3()} ;
                       <{OUTPUT_SCOPE}> ?scope ;
                       <{HAS_EXTERNAL_REFERENCE}> ?stream .
            }}"""


def stream_query(ref):
    """The query a named stream input records: exactly that stream."""
    return f"SELECT ?stream WHERE {{ BIND({URIRef(ref).n3()} AS ?stream) }}"


def _direct_output(selection):
    """Whether a selection is a direct output reference rather than a query."""
    return selection.upstream is not None and selection.query == output_query(
        selection.upstream, selection.upstream_port,
    )


def _selection_dict(selection):
    data = asdict(selection)
    data["aliases"] = [list(pair) for pair in selection.aliases]
    data["depends_on"] = sorted(set(data["depends_on"]))
    return data


def _selection_from_dict(item):
    item = dict(item)
    item["aliases"] = tuple(tuple(pair) for pair in item.get("aliases", ()))
    item["depends_on"] = tuple(item.get("depends_on", ()))
    return Selection(**item)


@dataclass(frozen=True)
class Output:
    """A measurement an app derives: one value per window and instance.

    The port name is its key in ``outputs`` and in ``calculate``'s result.
    ``value_kind="text"`` declares a port whose calculation returns strings.
    """

    unit: str | None = None
    quantity_kind: str | None = None
    label: str | None = None
    value_kind: str = "numeric"

    def to_dict(self):
        if self.value_kind != normalize_value_kind(self.value_kind):
            raise ValueError("output value_kind must be 'numeric' or 'text'")
        return asdict(self)


@dataclass(frozen=True)
class Replacement:
    """A canonical's single port: it continues the measurement it replaces.

    The quantity kind and value kind come from the replaced stream, and so
    does the unit unless ``unit`` names a compatible one.
    """

    of: str
    unit: str | None = None
    label: str | None = None


# What an app's outputs attach to, set by its scope: the scope entity
# (s223:hasProperty), the scope's point (only acq:outputScope, which every
# output carries), or nothing, for an app without for_each.
ATTACHMENTS = ("entity", "point", "none")
KINDS = ("app", "canonical")
# The single input and port of every canonical.
CANONICAL_INPUT = "measurement"
CANONICAL_PORT = "canonical"


def _json_parameters(values, what):
    if not isinstance(values, Mapping) or any(not isinstance(key, str) or not key for key in values):
        raise ValueError(f"{what} map names to values")
    try:
        _json(dict(values))
    except (TypeError, ValueError) as error:
        raise ValueError(f"{what} values must be JSON") from error
    return dict(values)


def _check_selection(selection, what):
    if not isinstance(selection, Selection):
        raise ValueError(f"{what} must be a Selection")
    if selection.view is not None and selection.view not in replacements.STORAGE_VIEWS:
        raise ValueError("selection view must be 'canonical' or 'raw'")
    for alias, _ in selection.aliases:
        if alias in RESERVED_COLUMNS:
            raise ValueError(f"query alias {alias!r} is a reserved frame column")


def _window_from_dict(window):
    if window["kind"] == "pointwise":
        return Pointwise()
    if window["kind"] == "fixed":
        return FixedBucket(duration(window["width_ns"]), window.get("origin_ns", 0))
    if window["kind"] == "rolling":
        return Rolling(
            duration(window["lookback_ns"]),
            duration(window["step_ns"]),
            duration(window.get("lookahead_ns", 0)),
            window.get("origin_ns", 0),
        )
    raise ValueError("only pointwise, fixed-bucket and rolling windows are supported")


@dataclass(frozen=True, kw_only=True)
class Declaration:
    """The compiler's form of an app or canonical, as the server stores and recompiles it.

    ``aq.App`` and ``aq.Canonical`` instances produce this form with
    ``to_dict``; the server rebuilds it with ``from_dict`` and validates it
    again. ``inputs`` maps each input label to its selection, and
    ``collections`` lists the labels that accept more than one stream.
    """

    name: str
    kind: TypeLiteral["app", "canonical"]
    inputs: Mapping[str, Selection]
    outputs: Mapping[str, Output | Replacement]
    function: PythonFunction
    window: Pointwise | FixedBucket | Rolling
    # The for_each query of a scoped app; None for one instance.
    scope: Selection | None = None
    collections: tuple[str, ...] = ()
    freshness: TypeLiteral["synchronous", "asynchronous"] = "synchronous"
    # Constants for every instance, and per-scope overrides keyed by scope URI.
    parameters: Mapping[str, Any] = field(default_factory=dict)
    scope_parameters: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    attach: str = "none"

    def to_dict(self):
        if not is_simple_name(self.name) or not self.outputs:
            raise ValueError(
                "apps require a simple name (letters, digits, _, ., -) and declared outputs"
            )
        if self.kind not in KINDS:
            raise ValueError(f"declaration kind must be one of {KINDS}")
        if not isinstance(self.window, (Pointwise, FixedBucket, Rolling)):
            raise ValueError("window must be aq.Pointwise(), aq.FixedBucket(...) or aq.Rolling(...)")
        if self.freshness not in ("synchronous", "asynchronous"):
            raise ValueError("app freshness must be 'synchronous' or 'asynchronous'")
        if self.attach not in ATTACHMENTS:
            raise ValueError(f"attach must be one of {ATTACHMENTS}")
        if not isinstance(self.function, PythonFunction):
            raise ValueError(f"app {self.name!r} requires a PythonFunction")
        function = self.function.to_dict()
        if not isinstance(self.inputs, Mapping) or not self.inputs:
            raise ValueError("an app declares at least one input")
        for label, selection in self.inputs.items():
            if not isinstance(label, str) or not label:
                raise ValueError("input labels must be nonempty strings")
            _check_selection(selection, f"input {label!r}")
        if set(self.collections) - set(self.inputs) or len(set(self.collections)) != len(self.collections):
            raise ValueError("collections must name distinct declared inputs")
        if any(not isinstance(key, str) or not key for key in self.outputs):
            raise ValueError("output port names must be nonempty")
        if self.kind == "canonical":
            if (set(self.inputs) != {CANONICAL_INPUT} or set(self.outputs) != {CANONICAL_PORT}
                    or not isinstance(self.outputs[CANONICAL_PORT], Replacement)
                    or self.outputs[CANONICAL_PORT].of != CANONICAL_INPUT):
                raise ValueError("a canonical has one input, 'measurement', which its one port replaces")
            if (function.get("sequential") or self.collections or self.scope is not None
                    or self.attach != "none" or self.freshness != "synchronous"):
                raise ValueError("a canonical is synchronous, not sequential, and has no for_each or collections")
            spec = self.outputs[CANONICAL_PORT]
            outputs = {CANONICAL_PORT: {"replaces": spec.of, "unit": spec.unit, "label": spec.label}}
        else:
            if any(not isinstance(spec, Output) for spec in self.outputs.values()):
                raise ValueError("each app output is an aq.Output")
            outputs = {port: spec.to_dict() for port, spec in self.outputs.items()}
            if (self.scope is None) != (self.attach == "none"):
                raise ValueError("an app attaches its outputs exactly when it has a for_each scope")
        if self.scope is not None:
            _check_selection(self.scope, "for_each")
            if self.scope.scope is None:
                raise ValueError("a for_each selection names its scope column")
        parameters = _json_parameters(self.parameters, "parameters")
        if not isinstance(self.scope_parameters, Mapping):
            raise ValueError("scope_parameters map scope URIs to parameters")
        scope_parameters = {
            str(scope): _json_parameters(values, f"scope_parameters[{scope!r}]")
            for scope, values in self.scope_parameters.items()
        }
        window = self.window.to_dict()
        if any(value % 1000 for key, value in window.items() if key.endswith("_ns")):
            raise ValueError("app windows must have microsecond precision")
        return dict(
            name=self.name,
            kind=self.kind,
            scope=None if self.scope is None else _selection_dict(self.scope),
            inputs=[{"input": label, "collection": label in self.collections, **_selection_dict(selection)}
                    for label, selection in self.inputs.items()],
            outputs=outputs,
            function=function,
            window=window,
            freshness=self.freshness,
            parameters=parameters,
            scope_parameters=scope_parameters,
            attach=self.attach,
        )

    @classmethod
    def from_dict(cls, data):
        required = {"name", "kind", "scope", "inputs", "outputs", "function", "window", "freshness",
                    "parameters", "scope_parameters", "attach"}
        if not isinstance(data, Mapping) or set(data) != required:
            raise ValueError(f"app fields must be {sorted(required)}")
        inputs, collections = {}, []
        for item in data["inputs"]:
            item = dict(item)
            label = item.pop("input")
            if item.pop("collection"):
                collections.append(label)
            if label in inputs:
                raise ValueError(f"input {label!r} is declared twice")
            inputs[label] = _selection_from_dict(item)
        declaration = cls(
            name=data["name"],
            kind=data["kind"],
            inputs=inputs,
            outputs={key: _output_from_dict(item) for key, item in data["outputs"].items()},
            function=PythonFunction.from_dict(data["function"]),
            window=_window_from_dict(data["window"]),
            scope=None if data["scope"] is None else _selection_from_dict(data["scope"]),
            collections=tuple(collections),
            freshness=data["freshness"],
            parameters=data["parameters"],
            scope_parameters=data["scope_parameters"],
            attach=data["attach"],
        )
        declaration.to_dict()
        return declaration


def _output_from_dict(item):
    if "replaces" in item:
        return Replacement(of=item["replaces"], unit=item.get("unit"), label=item.get("label"))
    return Output(**item)


def _scoped(declarations, name):
    """Whether an app has one instance per scope URI.

    An app is scoped by its ``for_each``. A canonical is scoped by the
    measurements it matches, or, reading an upstream output, by that
    upstream's scope.
    """
    declaration = declarations[name]
    if declaration["kind"] == "app":
        return declaration["scope"] is not None
    (item,) = declaration["inputs"]
    return _scoped(declarations, item["upstream"]) if item.get("upstream") else True


def _roles(declaration):
    """What the worker needs to build each input frame: collection or not, and its aliases."""
    return {item["input"]: {"collection": item["collection"],
                            "aliases": [alias for alias, _ in item["aliases"]]}
            for item in declaration["inputs"]}


def _output_metadata(rdf, name, scope, port, reference, spec, attach, resolved=None):
    """Graph metadata for one output stream and its point.

    Every output point names its app, port and scope (``acq:outputScope``).
    An app scoped by entity also attaches it to that entity; see
    ``ATTACHMENTS``. A replacement's point carries the unit, quantity kind
    and value kind it inherited, and is not attached to anything: reads and
    queries of the measurement it replaces already reach it.
    """
    if isinstance(spec, Replacement):
        resolved = resolved or {}
        unit, quantity_kind = resolved.get("unit"), resolved.get("quantity_kind")
        value_kind, on_scope = resolved.get("value_kind", "numeric"), False
    else:
        unit, quantity_kind = spec.unit, spec.quantity_kind
        value_kind, on_scope = spec.value_kind, attach == "entity"
    ref, point = URIRef(reference), URIRef(f"{reference}__point")
    rdf.add((ref, ACQUIRIUM_SOURCE_ID, Literal(_source_id(name))))
    rdf.add((ref, ACQUIRIUM_REF_NAME, Literal(_json([scope, port]))))
    rdf.add((ref, ACQUIRIUM_VALUE_KIND, Literal(value_kind)))
    rdf.add((point, RDF.type, VIRTUAL_POINT))
    rdf.add((point, RDF.type, S223.Property))
    if value_kind == "numeric" and unit and quantity_kind:
        rdf.add((point, RDF.type, S223.QuantifiableProperty))
    rdf.add((point, HAS_EXTERNAL_REFERENCE, ref))
    rdf.add((point, PRODUCED_BY, Literal(name)))
    rdf.add((point, OUTPUT_PORT, Literal(port)))
    rdf.add((point, OUTPUT_SCOPE, URIRef(scope) if looks_like_uri(scope) else Literal(scope)))
    if on_scope:
        if not looks_like_uri(scope):
            raise ValueError(f"app {name!r} attaches outputs to its scope, so scope {scope!r} must be a URI")
        rdf.add((URIRef(scope), S223.hasProperty, point))
    rdf.add((point, RDFS.label, Literal(spec.label or f"{name} {port}")))
    if unit:
        rdf.add((point, HAS_UNIT, URIRef(unit)))
    if quantity_kind:
        rdf.add((point, HAS_QUANTITY_KIND, URIRef(quantity_kind)))


def output_reference(app: str, scope: str, port: str) -> str:
    """The stream an app instance publishes ``port`` to."""
    return str(compute_stream_uri(_source_id(app), _json([scope, port])))


# An app's operators are "<app>:<scope digest>", one per installed instance.
def _operator_id(app: str, scope: str) -> str:
    return f"{app}:{_digest(scope)}"


def _definition(app) -> dict[str, Any]:
    """An app's validated declaration, from a declaration object or its dict form."""
    if hasattr(app, "to_dict"):
        app = app.to_dict()
    return Declaration.from_dict(app).to_dict()


def _window_and_roles(declaration):
    spec = declaration["window"]
    if spec["kind"] == "pointwise":
        window = {"anchors": {"instant": {}}, "body": "point"}
    elif spec["kind"] == "fixed":
        window = {
            "anchors": {"grid": {"origin": spec.get("origin_ns", 0), "step": spec["width_ns"]}},
            "body": "bucket",
        }
    else:
        window = {
            "anchors": {"grid": {"origin": spec.get("origin_ns", 0), "step": spec["step_ns"]}},
            "body": "point",
        }
    reach = {"span": {"before": spec.get("lookback_ns", 0), "after": spec.get("lookahead_ns", 0)}}
    roles = {item["input"]: {"reach": reach, "driving": True, "reads": "bound"}
             for item in declaration["inputs"]}
    return window, roles


def _plan_id(plan):
    return f"acquirium:{_digest(plan)}"


# Keep original source bytes available when compiling a later declaration.
MODULE_DIRECTORY = "app-functions"


def _source_id(name):
    return f"{DERIVED_SOURCE_PREFIX}{name}"


def _describe(match):
    """How a change report names one bound match: its point, else its stream."""
    return match.get("point") or match["selected"]


def binding_changes(before, after):
    """Instance and binding changes between two compile reports of one app.

    Each change names the instance's scope and, for a binding, the input
    label, what it matched before and after, and a message. Bindings have
    unbounded validity, so a changed match applies to all stored readings.
    A change of stage alone (the same measurement, now read through another
    canonical stage) is reported too.
    """
    old = {item["scope"]: item for item in (before or {}).get("instances", [])}
    new = {item["scope"]: item for item in (after or {}).get("instances", [])}
    changes = []
    for scope in sorted(old.keys() | new.keys()):
        if scope not in old:
            changes.append({"scope": scope, "change": "added", "message": f"{scope}: new instance"})
            continue
        if scope not in new:
            changes.append({"scope": scope, "change": "removed", "message": f"{scope}: instance removed"})
            continue
        for label in sorted(old[scope]["inputs"].keys() | new[scope]["inputs"].keys()):
            was = old[scope]["inputs"].get(label, {}).get("matches", [])
            now = new[scope]["inputs"].get(label, {}).get("matches", [])
            matched = sorted(map(_describe, was)), sorted(map(_describe, now))
            if matched[0] != matched[1]:
                described = [", ".join(items) or "nothing" for items in matched]
                changes.append({
                    "scope": scope, "input": label, "change": "binding",
                    "before": matched[0], "after": matched[1],
                    "message": f"{scope} / {label}: {described[0]} → {described[1]}. "
                               "This change applies to all stored readings and may revise past results.",
                })
                continue
            stages = sorted(item["stream"] for item in was), sorted(item["stream"] for item in now)
            if stages[0] != stages[1]:
                changes.append({
                    "scope": scope, "input": label, "change": "stage",
                    "before": stages[0], "after": stages[1],
                    "message": f"{scope} / {label}: now reads {', '.join(stages[1]) or 'nothing'} "
                               f"instead of {', '.join(stages[0]) or 'nothing'}.",
                })
    return changes


def _warnings(report):
    """One line per instance that is not running, naming the inputs that hold it back."""
    lines = []
    for item in report.get("instances", []):
        if item["status"] == "ready":
            continue
        for label, entry in sorted(item["inputs"].items()):
            if entry["status"] == "waiting":
                lines.append(f"{item['scope']}: input {label!r} matches no streams")
            elif entry["status"] == "ambiguous":
                candidates = ", ".join(sorted(map(_describe, entry["matches"])))
                lines.append(f"{item['scope']}: input {label!r} matches several measurements: {candidates}")
    return lines


class AmbiguousInputs(ValueError):
    """Installing would leave instances whose ordinary inputs match several streams."""


class Apps:
    """The installed app declarations, their compiled plan, and its reports.

    ``state`` holds the adopted declarations and plan; ``report`` holds the
    compiler's per-instance readiness for each app. Every change goes
    through ``_install`` under ``lock``, and is adopted only once the engine
    publishes the plan, so readers never see declarations the engine has not
    accepted.
    """

    def __init__(self, core, graph, directory, *, converter=None, lock=None, catalog=None):
        self.core, self.graph, self.converter = core, graph, converter
        self.lock = lock if lock is not None else RLock()
        self.directory = Path(directory)
        # Captured calculation and helper sources. Escapement writes the
        # generated wrapper modules beside them under their own names.
        self._modules = ContentStore(self.directory / MODULE_DIRECTORY, ".py")
        self.catalog = catalog
        self._catalog_revision = None
        self._revision = -1
        self.error = None
        # The installed compilation's instances and bindings, per app.
        self.report = {}
        self.state = {"apps": {}, "plan": None}
        self._pending = None

    def _artifact(self, code):
        """Durably retain immutable module bytes under their content hash."""
        self._modules.put(code)

    def _source(self, function):
        """Read the declared source at its content hash, from the module
        cache or else from the file the declaration was built from."""
        digest = function["sha256"]
        if not is_sha256(digest):
            raise ValueError("Python calculations require a SHA-256 content hash")
        code = self._modules.get(digest)
        if code is None:
            try:
                code = Path(function["path"]).read_bytes()
            except OSError as error:
                raise ValueError(f"cannot read Python calculation {function['path']!r}: {error}") from error
            if sha256(code).hexdigest() != digest:
                raise ValueError(
                    f"{function['path']} changed since its app was declared; "
                    "build the app again before installing it"
                )
        return code

    def _rows(self, name, role, selection, declarations, outputs, bindings, units, candidate_sources, graph):
        """The ``(scope, stream, aliases, unit, point)`` rows one selection matches.

        A scope of None binds the row to every instance of the app.
        """
        if _direct_output(selection):
            upstream, port = selection.upstream, selection.upstream_port
            scoped = _scoped(declarations, upstream)
            if scoped and not _scoped(declarations, name):
                raise ValueError(
                    f"app {name!r} input {role!r} reads {upstream!r}.output({port!r}), which has one "
                    "instance per scope, but this app has no for_each; select those outputs with a "
                    "query and bind it to a collection input"
                )
            declared = declarations[upstream]["outputs"][port]
            rows = []
            for scope, ports in outputs[upstream].items():
                stream = ports[port]
                # A canonical stage has one binding per instance; it passes
                # on that binding's aliases and unit.
                upstream_rows = bindings.get((upstream, scope), [])
                aliases, unit = {}, declared.get("unit")
                if len(upstream_rows) == 1:
                    aliases = json.loads(upstream_rows[0]["context"])["aliases"]
                    unit = unit or units.get((upstream, upstream_rows[0]["role"], upstream_rows[0]["stream"]))
                rows.append((scope if scoped else None, stream, aliases, unit, f"{stream}__point"))
            return rows
        result = graph.query_with_sources(selection.query, candidate_sources(selection.depends_on))
        columns = result.get("columns", [])
        if selection.stream not in columns or (selection.scope and selection.scope not in columns):
            raise ValueError("selection must return its declared stream and scope columns")
        excluded = {
            ref for ports in outputs.get(selection.exclude_app, {}).values() for ref in ports.values()
        }
        rows = []
        for values in result.get("rows", []):
            row = dict(zip(columns, values))
            stream = row[selection.stream]
            # Rows of another measurement's UNION branch, such as the point
            # a chained measurement starts from.
            if stream is None or str(stream) in excluded:
                continue
            scope = row.get(selection.scope) if selection.scope else None
            if selection.scope and scope is None:
                continue
            aliases = {alias: str(row[column]) for alias, column in selection.aliases
                       if row.get(column) is not None}
            unit = row.get(selection.unit) if selection.unit else None
            unit = unit or (row.get(selection.point_unit) if selection.point_unit else None)
            point = row.get(selection.point) if selection.point else None
            rows.append((None if scope is None else str(scope), str(stream), aliases,
                         unit and str(unit), point and str(point)))
        return rows

    def _scopes(self, name, declaration, candidate_sources, graph):
        """The distinct scope URIs an app's ``for_each`` selection enumerates."""
        selection = _selection_from_dict(declaration["scope"])
        result = graph.query_with_sources(selection.query, candidate_sources(selection.depends_on))
        columns = result.get("columns", [])
        if selection.scope not in columns:
            raise ValueError(f"app {name!r} for_each selection must return its scope column")
        index = columns.index(selection.scope)
        return sorted({str(row[index]) for row in result.get("rows", []) if row[index] is not None})

    def _compile(self, declarations, apps, graph):
        """Resolve declared scopes and inputs against the graph into a plan.

        Apps compile in dependency order, so a query that names another app
        with ``app=`` sees that app's candidate outputs, and a direct output
        reference can link to the instances before it. Each binding's
        context holds the aliases its query row matched, which a collection
        frame shows as columns, and a canonical's unit conversion. Returns
        the plan of ready instances, their output metadata, and a report of
        every instance, ready or not.
        """
        dependencies = {name: set() for name in sorted(declarations)}
        for name, declaration in declarations.items():
            selections = list(declaration["inputs"])
            if declaration["scope"] is not None:
                selections.append({"input": "for_each", **declaration["scope"]})
            for item in selections:
                upstream, port = item.get("upstream"), item.get("upstream_port")
                for dependency in item.get("depends_on", ()):
                    if dependency not in declarations:
                        raise ValueError(
                            f"app {name!r} input {item['input']!r} reads app {dependency!r}, "
                            "which is not configured; list both in [[apps]]"
                        )
                    dependencies[name].add(dependency)
                if upstream is None:
                    continue
                if port not in declarations.get(upstream, {}).get("outputs", {}):
                    raise ValueError(
                        f"app {name!r} input {item['input']!r} needs output {port!r} "
                        f"of app {upstream!r}, which is not configured"
                    )
                dependencies[name].add(upstream)
        try:
            order = tuple(TopologicalSorter(dependencies).static_order())
        except CycleError as error:
            raise ValueError(f"app dependency cycle: {' -> '.join(error.args[1])}") from error

        plan = {"templates": [], "instances": [], "bindings": []}
        bindings = {}
        outputs = {name: {} for name in apps}
        metadata = {}
        instances_by_app = {name: [] for name in apps}

        def candidate_sources(names):
            """Build output RDF after the named predecessor instances exist."""
            missing = set(names) - metadata.keys()
            if missing:
                ancestors = set(missing)
                pending = list(missing)
                while pending:
                    earlier = dependencies[pending.pop()] - ancestors
                    pending.extend(earlier)
                    ancestors.update(earlier)
                instances = [row for row in plan["instances"] if row["template"] in ancestors]
                resolved = {}
                if any(replacements.claimed_inputs(declarations[name]) for name in missing):
                    streams = self._replacement_metadata(instances, bindings, declarations, graph)
                    resolved, _ = replacements.resolve_claims(
                        instances, bindings, declarations, streams, self._compatible_units,
                    )
                for name in missing:
                    metadata[name] = self._output_graph(apps[name], instances_by_app[name], resolved)
            return {_source_id(name): metadata[name] for name in names}

        # The selection and unit behind each bound input, so a rebound input
        # can convert from, and report, the unit it ends up reading; and what
        # each binding matched, for preview and inspection.
        selected, units, matched = {}, {}, {}
        for name in order:
            app, declaration = apps[name], declarations[name]
            scoped_rows, shared_rows = {}, []
            for role, selection in app.inputs.items():
                conversion = (
                    self._conversions(selection.target_unit) if selection.target_unit else None
                )
                rows = self._rows(name, role, selection, declarations, outputs, bindings, units,
                                  candidate_sources, graph)
                for scope, stream, aliases, unit, point in rows:
                    context = {"aliases": aliases}
                    if conversion is not None:
                        if not unit or self.converter is None:
                            raise ValueError(
                                f"app {name!r} converts to {selection.target_unit}, "
                                f"but stream {stream} has no unit"
                            )
                        context["conversion"] = conversion(unit)
                    row = {"template": name, "role": role, "stream": stream,
                           "valid_from": None, "valid_to": None, "context": _json(context)}
                    found = {"selected": stream, "point": point, "aliases": aliases}
                    (shared_rows if scope is None else scoped_rows.setdefault(scope, [])).append(
                        (row, conversion, found))
                    units[name, role, stream] = unit
            if declaration["kind"] == "canonical":
                # One instance per measurement matched, or per upstream instance.
                keys = sorted(scoped_rows) if _scoped(declarations, name) else [name]
            elif declaration["scope"] is not None:
                keys = self._scopes(name, declaration, candidate_sources, graph)
            else:
                keys = [name]
            for key in keys:
                rows, seen = [], set()
                for row, conversion, found in scoped_rows.get(key, []) + shared_rows:
                    # A query can return one stream on several rows, such as
                    # two paths to the same point; it is still one binding.
                    if (row["role"], row["stream"]) in seen:
                        continue
                    seen.add((row["role"], row["stream"]))
                    rows.append(dict(row, instance=key))
                    selected.setdefault((name, key, row["role"], row["stream"]), conversion)
                    matched[(name, key, row["role"], row["stream"])] = found
                bindings[name, key] = rows
                parameters = {**declaration["parameters"], **declaration["scope_parameters"].get(key, {})}
                ports = {port: output_reference(name, key, port) for port in sorted(app.outputs)}
                outputs[name][key] = ports
                instance = {
                    "template": name, "key": key, "outputs": ports,
                    "parameters": parameters, "annotations": None,
                }
                instances_by_app[name].append(instance)
                plan["instances"].append(instance)

        plan["instances"].sort(key=lambda row: (row["template"], row["key"]))
        streams = {}
        if any(map(replacements.claimed_inputs, declarations.values())):
            streams = self._replacement_metadata(plan["instances"], bindings, declarations, graph)
        views = replacements.input_views(declarations)

        def rebind(binding, target, metadata):
            # The input now reads the stage's unit, and a canonical's
            # conversion starts from it.
            name, role, key = binding["template"], binding["role"], binding["instance"]
            unit = metadata.get("unit") or units.get((name, role, binding["stream"]))
            units[name, role, target] = unit
            matched[(name, key, role, target)] = matched[(name, key, role, binding["stream"])]
            conversion = selected[(name, key, role, binding["stream"])]
            if conversion is None or not unit:
                return dict(binding, stream=target)
            context = json.loads(binding["context"])
            context["conversion"] = conversion(unit)
            return dict(binding, stream=target, context=_json(context))

        resolved = replacements.compile(
            plan, bindings, declarations, views, streams=streams, previous_plan=self.state["plan"],
            compatible=self._compatible_units, rebind=rebind,
        )
        statuses = self._readiness(plan, bindings, declarations)
        plan["instances"] = [row for row in plan["instances"]
                             if (row["template"], row["key"]) not in statuses]
        installed = {(row["template"], row["key"]) for row in plan["instances"]}
        plan["bindings"] = sorted(
            (row for key, rows in bindings.items() if key in installed for row in rows),
            key=lambda row: (row["template"], row["instance"], row["role"], row["stream"], row["context"]),
        )
        self._check_units(declarations, plan["bindings"], units)
        for name in instances_by_app:
            instances_by_app[name] = [row for row in instances_by_app[name]
                                      if (row["template"], row["key"]) in installed]
        metadata = {
            name: self._output_graph(app, instances_by_app[name], resolved) for name, app in apps.items()
        }
        report = {}
        for name in apps:
            items = []
            for key in sorted(outputs[name]):
                status, problems = statuses.get((name, key), ("ready", {}))
                inputs = {}
                for role in apps[name].inputs:
                    rows = [row for row in bindings[name, key] if row["role"] == role]
                    inputs[role] = {
                        "status": problems.get(role, "bound"),
                        "matches": [{"stream": row["stream"], **matched[(name, key, role, row["stream"])]}
                                    for row in rows],
                    }
                items.append({"scope": key, "status": status, "inputs": inputs})
            report[name] = {"instances": items}
        return plan, metadata, report

    @staticmethod
    def _readiness(plan, bindings, declarations):
        """Find the instances that cannot run, and drop bindings to their outputs.

        An ordinary input needs exactly one stream: none leaves the instance
        waiting, several make it ambiguous. A collection waits for its first
        stream. An instance that cannot run publishes nothing, so a binding
        to its outputs is removed, which can hold back the instances reading
        them in turn. Returns ``{(app, scope): (status, {input: problem})}``.
        """
        owner = {ref: (row["template"], row["key"]) for row in plan["instances"]
                 for ref in row["outputs"].values()}
        collections = {name: {item["input"] for item in declaration["inputs"] if item["collection"]}
                       for name, declaration in declarations.items()}
        statuses, changed = {}, True
        while changed:
            changed = False
            for row in plan["instances"]:
                key = (row["template"], row["key"])
                rows = [item for item in bindings[key] if owner.get(item["stream"]) not in statuses]
                bindings[key] = rows
                if key in statuses:
                    continue
                counts = Counter(item["role"] for item in rows)
                problems = {}
                for item in declarations[row["template"]]["inputs"]:
                    role = item["input"]
                    if counts[role] == 0:
                        problems[role] = "waiting"
                    elif counts[role] > 1 and role not in collections[row["template"]]:
                        problems[role] = "ambiguous"
                if problems:
                    status = "ambiguous" if "ambiguous" in problems.values() else "waiting"
                    statuses[key] = (status, problems)
                    changed = True
        return statuses

    @staticmethod
    def _check_units(declarations, bindings, units):
        """Refuse a collection that reads streams in different units.

        A calculation sees bare values, so one input must have one unit. A
        canonical reads each stream on its own and may convert it, so its
        input is exempt; a canonical with ``unit=`` is how streams in
        different units are normalized for an app.
        """
        found = {}
        for row in bindings:
            name, role = row["template"], row["role"]
            if replacements.claimed_inputs(declarations[name]):
                continue
            unit = units.get((name, role, row["stream"]))
            if unit:
                found.setdefault((name, row["instance"], role), {}).setdefault(unit, []).append(row["stream"])
        for (name, scope, role), by_unit in sorted(found.items()):
            if len(by_unit) > 1:
                listed = "; ".join(f"{unit}: {', '.join(sorted(set(streams)))}"
                                   for unit, streams in sorted(by_unit.items()))
                raise ValueError(
                    f"app {name!r} input {role!r} reads streams in different units for {scope} ({listed}); "
                    "normalize them with an aq.Canonical that sets unit="
                )

    @staticmethod
    def _output_graph(app, instances, resolved):
        """Project an app's candidate output points without changing the live graph."""
        graph = Graph()
        for instance in instances:
            for port, spec in app.outputs.items():
                ref = instance["outputs"][port]
                _output_metadata(graph, app.name, instance["key"], port, ref, spec, app.attach, resolved.get(ref))
        return graph

    def _compatible_units(self, before, after):
        """Whether a replacement may express its input's values in another unit."""
        if self.converter is None:
            raise ValueError("changing a replacement's unit needs unit conversion support")
        converter = self.converter()
        return converter.check_compatible(converter.resolve_unit(before), converter.resolve_unit(after))

    def _replacement_metadata(self, instances, bindings, declarations, graph):
        # Candidate ordinary outputs need no graph lookup; replacement outputs
        # inherit theirs in replacements.compile. Read missing source metadata
        # in one batch, without inspecting unrelated registrations.
        streams, sources = {}, set()
        for instance in instances:
            name, scope = instance["template"], instance["key"]
            declaration = declarations[name]
            claimed = replacements.claimed_inputs(declaration)
            for port, spec in declaration["outputs"].items():
                if port not in claimed:
                    streams[instance["outputs"][port]] = spec
            roles = set(claimed.values())
            sources.update(row["stream"] for row in bindings[name, scope] if row["role"] in roles)
        missing = sources - streams.keys()
        if not missing:
            return streams
        refs = " ".join(URIRef(ref).n3() for ref in sorted(missing))
        result = graph.sparql_query(f"""
            SELECT ?stream ?value_kind ?unit ?quantity_kind WHERE {{
                VALUES ?stream {{ {refs} }}
                ?stream <{ACQUIRIUM_SOURCE_ID}> ?source .
                OPTIONAL {{ ?stream <{ACQUIRIUM_VALUE_KIND}> ?declared_kind . }}
                OPTIONAL {{ ?stream <{INFERRED_VALUE_KIND}> ?inferred_kind . }}
                BIND(COALESCE(?declared_kind, ?inferred_kind) AS ?value_kind)
                OPTIONAL {{ ?point <{HAS_EXTERNAL_REFERENCE}> ?stream .
                    OPTIONAL {{ ?point <{HAS_UNIT}> ?point_unit . }}
                    OPTIONAL {{ ?point <{HAS_QUANTITY_KIND}> ?quantity_kind . }}
                }}
                OPTIONAL {{ ?stream <{HAS_UNIT}> ?ref_unit . }}
                BIND(COALESCE(?ref_unit, ?point_unit) AS ?unit)
            }}
        """, wait_for_fresh=True)
        for row in result.get("rows", []):
            values = dict(zip(result["columns"], row))
            ref = str(values.pop("stream"))
            spec = {key: str(value) if value is not None else None for key, value in values.items()}
            spec["value_kind"] = normalize_value_kind(spec.get("value_kind"))
            if ref in streams and streams[ref] != spec:
                raise ValueError(f"replacement input {ref!r} has conflicting metadata")
            streams[ref] = spec
        return streams

    def _conversions(self, target_unit):
        """The conversion context an input in each unit carries to
        ``target_unit``. Each unit resolves once, on first use, however many
        streams a selection matches."""

        @functools.cache
        def target():
            return self.converter().resolve_unit(target_unit)

        @functools.cache
        def context(unit):
            converter = self.converter()
            source = converter.resolve_unit(unit)
            if not converter.check_compatible(source, target()):
                raise ValueError("incompatible input/output units")
            return dict(
                from_multiplier=str(source.multiplier),
                from_offset=str(source.offset),
                to_multiplier=str(target().multiplier),
                to_offset=str(target().offset),
            )

        return context

    def _function(self, declaration, previous, *, redeploy=False):
        """Prepare new wrapper bytes or retain an existing artifact on recovery."""
        function = declaration["function"]
        # The worker checks each port's results against its value kind and
        # builds each input's frame from its role.
        ports = {port: spec.get("value_kind", "numeric") for port, spec in sorted(declaration["outputs"].items())}
        roles = _roles(declaration)
        sequential = function.get("sequential", False)
        canonical = declaration["kind"] == "canonical"
        window = declaration["window"]
        runtime = None
        if previous is not None:
            old = previous["annotations"]["app"]
            old_runtime = previous["annotations"]["runtime"]

            def identity(spec):
                result = {key: value for key, value in spec.items() if key not in ("path", "helpers")}
                result["helpers"] = sorted((helper["name"], helper["sha256"])
                                           for helper in spec.get("helpers", ()))
                return result

            if (identity(old["function"]) == identity(function) and _roles(old) == roles
                    and all(old[field] == declaration[field] for field in ("kind", "outputs", "window"))):
                if not redeploy:
                    return previous["definition"]["function"], [], old_runtime
                runtime = runtime_manifest(function.get("dependencies", ()))
                if old_runtime == runtime:
                    return previous["definition"]["function"], [], old_runtime

        runtime = runtime if runtime is not None else runtime_manifest(function.get("dependencies", ()))
        source = self._source(function)
        helpers = {helper["name"]: (helper["path"], self._source(helper))
                   for helper in sorted(function.get("helpers", ()), key=lambda helper: helper["name"])}
        code = (
            "from acquirium.function_runtime import load_calculation as __acquirium_load\n"
            f"__acquirium_calculate = __acquirium_load(globals(), {source!r}, {function['path']!r}, "
            f"{function['entrypoint']!r}, {window!r}, {ports!r}, {roles!r}, {canonical!r}, "
            f"{sequential!r}, {runtime!r}, {helpers!r})\n"
        ).encode()
        digest = sha256(code).hexdigest()
        return {
            "module": f"aq_app_{digest}", "name": "__acquirium_calculate",
            "digest": digest, "mode": "per_window",
        }, [("", source), *(("", contents) for _, contents in helpers.values()),
            ("aq_app_", code)], runtime

    def _candidate(self, declarations, *, redeploy=()):
        """Build a candidate plan, the module artifacts it needs, and its compile report."""
        if not declarations:
            empty = {"templates": [], "instances": [], "bindings": []}
            return empty, [], self.graph.graph_status()["source_version"], {}
        apps = {name: Declaration.from_dict(declaration) for name, declaration in declarations.items()}
        desired = {_source_id(name) for name in declarations}
        sources = self.graph.app_sources() | desired
        with self.graph.selection_snapshot(sources) as view:
            view.stage({source: Graph() for source in sources - desired})
            plan, metadata, report = self._compile(declarations, apps, view)

        old = {row["id"]: row for row in (self.state["plan"] or {}).get("templates", [])}
        modules = []
        for name, declaration in sorted(declarations.items()):
            function, artifacts, runtime = self._function(
                declaration, old.get(name), redeploy=name in redeploy,
            )
            modules.extend(artifacts)
            window, roles = _window_and_roles(declaration)
            ports = sorted(declaration["outputs"])
            if declaration["function"].get("sequential"):
                previous_role = "__acquirium_previous"
                while previous_role in roles:
                    previous_role += "_"
                roles[previous_role] = {
                    "reach": {"latest": {"max_age": None}}, "driving": False,
                    "reads": {"own_ports": ports},
                }
            plan["templates"].append({
                "id": name,
                "definition": {
                    "function": function, "window": window, "roles": roles,
                    "ports": ports, "freshness": apps[name].freshness,
                },
                "annotations": {
                    "app": declaration,
                    "graph": sorted(metadata[name].serialize(format="nt").splitlines()),
                    "report": report[name],
                    "runtime": runtime,
                },
            })
        return plan, modules, view.revision, report

    def _adopt(self, plan, revision=None):
        """Project a published plan's declarations and metadata back into Acquirium."""
        declarations, sources, report = {}, {}, {}
        for template in plan["templates"]:
            name, annotation = template["id"], template["annotations"]
            if not annotation or "app" not in annotation:
                raise ValueError(f"template {name!r} has no Acquirium declaration")
            declarations[name] = annotation["app"]
            sources[_source_id(name)] = Graph().parse(data="\n".join(annotation["graph"]), format="nt")
            report[name] = annotation["report"]
        before, after = self.graph.project_app_sources(sources)
        self.state = {"apps": declarations, "plan": plan}
        self.report = report
        self._revision = after if revision == before else -1
        self.error = None

    def _settle(self, *, snapshot=None):
        """Adopt the pending plan once it publishes. A reader supplies its
        snapshot so adoption and inspection use the same publication cut."""
        if self._pending is None:
            return
        receipt, revision = self._pending
        if snapshot is None:
            snapshot = self.core.wait(receipt)
        (epoch,) = self.core.engine.epochs_of([receipt])
        if epoch is None or epoch > snapshot.epoch:
            return
        if self.catalog is not None:
            self._catalog_revision = snapshot.catalog_revision
        self._adopt(snapshot.plan(), revision)
        self._pending = None

    def recover(self):
        """Adopt the published plan at startup, without waiting for requests
        accepted before the restart. While those are pending, the plan they
        may publish is adopted, and the graph recompiled against it, by the
        next change or snapshot read, which waits for them.

        A plan whose declarations predate the class-based form cannot be
        adopted; the error says to start from a fresh data directory.
        """
        with self.lock:
            status = self.core.engine.status()
            snapshot = self.core.engine.snapshot()
            if self.catalog is not None:
                self._catalog_revision = snapshot.catalog_revision
            plan = snapshot.plan()
            for template in plan["templates"]:
                declaration = (template.get("annotations") or {}).get("app")
                if isinstance(declaration, Mapping) and "kind" not in declaration:
                    raise ValueError(
                        f"app {template['id']!r} was installed by an earlier Acquirium whose app "
                        "declarations cannot be upgraded; start from a new data directory"
                    )
            self._adopt(plan)
            if status["pending"]:
                self._pending = Receipt(status["accepted"]), None
            else:
                self.reconcile()

    def _install(self, declarations, *, redeploy=(), strict=False):
        """Activate a changed plan and adopt it after the engine publishes it.

        ``strict`` refuses a plan that would leave an instance ambiguous,
        as installing a configuration does; a graph change only reports it.
        """
        plan, modules, revision, report = self._candidate(declarations, redeploy=redeploy)
        if strict:
            ambiguous = [line for name in sorted(report) for line in _warnings(report[name])
                         if "several measurements" in line]
            if ambiguous:
                raise AmbiguousInputs("ambiguous app inputs:\n  " + "\n  ".join(ambiguous))
        changed = plan != self.state["plan"]
        catalog_revision = self.catalog(plan) if self.catalog is not None else None
        if changed or catalog_revision != self._catalog_revision:
            supplied = []
            for prefix, code in modules:
                if prefix:
                    digest = sha256(code).hexdigest()
                    name = f"{prefix}{digest}"
                    file = str((self.directory / MODULE_DIRECTORY / f"{name}.py").absolute())
                    supplied.append((name, digest, file, False, code))
                else:
                    self._artifact(code)
            receipt = (
                self.core.activate(uuid4().hex, plan, modules=supplied) if catalog_revision is None
                else self.core.publish_catalog(uuid4().hex, catalog_revision, plan if changed else None,
                                               modules=supplied)
            )
            self._pending = receipt, revision
            self._settle()
        else:
            self._adopt(plan, revision)

    def refresh(self):
        """Recompile the adopted declarations when the source graph has changed."""
        with self.lock:
            self._settle()
            if self._revision == self.graph.graph_status()["source_version"]:
                return
            try:
                self._install(dict(self.state["apps"]))
            except Exception as error:
                self.error = f"{type(error).__name__}: {error}"
                raise

    def reconcile(self) -> dict[str, str]:
        """Refresh after a committed graph change or startup and report any error.

        The published plan remains the recovery point when compilation fails.
        """
        with self.lock:
            try:
                self.refresh()
            except Exception as error:
                self.error = f"{type(error).__name__}: {error}"
                logging.getLogger(__name__).warning("App reconciliation failed: %s", self.error)
                return {"app_reconciliation_error": self.error}
        return {}

    def catch_up(self, timeout: float = 30.0) -> bool:
        """Wait until the published plan reflects the graph as of this call,
        and return whether it does.

        A graph write lands before the plan compiled from it publishes, so a
        reader that resolves streams in the graph and then reads the latest
        epoch can find outputs the plan does not hold yet. An install under
        way finishes first; a write that nothing has installed yet is
        installed here. Gives up after waiting ``timeout`` seconds for an
        install, or when installing fails, whose error ``inspect`` reports.
        """
        revision = self.graph.graph_status()["source_version"]
        if self._revision >= revision or (self.catalog is None and not self.state["apps"]):
            return True
        if not self.lock.acquire(timeout=timeout):
            return False
        try:
            if self._revision < revision:
                self.refresh()
        except Exception:
            return False
        finally:
            self.lock.release()
        return self._revision >= revision

    def reflects_revision(self, revision):
        """Whether the adopted plan was compiled for the requested graph view."""
        return self._revision == revision

    def _definitions(self, apps):
        definitions = [_definition(app) for app in apps]
        names = [definition["name"] for definition in definitions]
        duplicates = sorted(name for name, count in Counter(names).items() if count > 1)
        if duplicates:
            raise ValueError(f"two declarations are named {', '.join(map(repr, duplicates))}")
        return dict(zip(names, definitions))

    def apply(self, apps, *, dry_run=False):
        """Install exactly ``apps``, as the configuration lists them.

        Apps not listed are removed; listed apps whose declaration is
        unchanged keep their outputs, and each is rechecked against its
        runtime, so a pinned distribution's upgrade takes effect. Nothing
        changes if any declaration fails to compile or leaves an instance
        ambiguous. ``dry_run`` reports the differences instead: the apps
        added, removed and kept, and each app's instance and binding
        changes.
        """
        with self.lock:
            self._settle()
            declarations = self._definitions(apps)
            installed = set(self.state["apps"])
            if dry_run:
                plan, _, _, report = self._candidate(declarations, redeploy=set(declarations))
                return {
                    "dry_run": True,
                    "added": sorted(declarations.keys() - installed),
                    "removed": sorted(installed - declarations.keys()),
                    "kept": sorted(declarations.keys() & installed),
                    "apps": self._previews(plan, report, declarations),
                }
            self._install(declarations, redeploy=set(declarations), strict=True)
            return {
                "dry_run": False,
                "added": sorted(declarations.keys() - installed),
                "removed": sorted(installed - declarations.keys()),
                "kept": sorted(declarations.keys() & installed),
                "apps": [self.inspect(name) for name in sorted(declarations)],
            }

    def preview(self, apps):
        """Report what installing ``apps`` beside the installed set would do, changing nothing.

        Each report lists every instance, ready or not, with what each input
        matched and the stage it reads, the binding changes from the
        installed version, and the engine's estimate of the work.
        """
        with self.lock:
            self._settle()
            definitions = self._definitions(apps)
            declarations = {**self.state["apps"], **definitions}
            plan, _, _, report = self._candidate(declarations, redeploy=set(definitions))
            return self._previews(plan, report, definitions)

    def _previews(self, plan, report, names):
        preview = self.core.engine.preview(plan)
        templates = {t["id"]: t for t in plan["templates"]}
        work = {}
        for (template_id, key), counts in preview["instances"].items():
            work.setdefault(template_id, {})[key] = counts
        result = []
        for name in sorted(names):
            template = templates[name]
            instances = [
                {**item, **({"work": work[name][item["scope"]]} if item["scope"] in work.get(name, {}) else {})}
                for item in report[name]["instances"]
            ]
            result.append({
                "name": name, "dry_run": True, "plan": _plan_id(plan),
                "active_plan": _plan_id(self.state["plan"]), "epoch": preview["base"],
                "freshness": template["definition"]["freshness"],
                "warnings": _warnings(report[name]),
                "changes": binding_changes(self.report.get(name), report[name]),
                "within_limits": all(counts["within_limits"] for counts in work.get(name, {}).values()),
                "instances": instances,
            })
        return result

    def inspect(self, name):
        return self._inspect([name])[0]

    def list(self):
        return self._inspect()

    def _inspect(self, names=None):
        with self.lock:
            snapshot = self.core.engine.snapshot()
            self._settle(snapshot=snapshot)
            declarations, plan = self.state["apps"], self.state["plan"]
            report, pending, error = self.report, self._pending is not None, self.error
        names = sorted(declarations) if names is None else names
        if not names:
            return []
        for name in names:
            if name not in declarations:
                raise KeyError(name)

        selected = set(names)
        specs = {row["id"]: row["definition"] for row in plan["templates"] if row["id"] in selected}
        instances = {}
        streams = []
        for row in plan["instances"]:
            if row["template"] in selected:
                instances[row["template"], row["key"]] = row
                streams.extend(row["outputs"].values())
        failures_by_app = {}
        failed_streams = self.core.failures(snapshot, streams) if streams else []
        for stream in failed_streams:
            name, scope = stream["instance"]
            failures_by_app.setdefault(name, {})[scope] = stream["behind"]

        active_plan = _plan_id(plan)
        result = []
        for name in names:
            definition, spec = declarations[name], specs[name]
            failures = failures_by_app.get(name, {})
            items = []
            for item in report[name]["instances"]:
                scope = item["scope"]
                instance = instances.get((name, scope))
                entry = {"scope": scope, "status": item["status"], "inputs": item["inputs"]}
                if instance is not None:
                    failure = failures.get(scope)
                    entry["status"] = (
                        "pending" if pending
                        else "active" if failure is None
                        else "failed" if "message" in failure
                        else "refreshing" if failure["reason"] == "refreshing"
                        else "stale"
                    )
                    entry.update(
                        id=_operator_id(name, scope), outputs=instance["outputs"],
                        parameters=instance["parameters"],
                        version=_digest([spec, instance["parameters"], instance["outputs"],
                                         instance["annotations"]]),
                    )
                    if failure is not None:
                        entry["failure"] = failure
                items.append(entry)
            errors = [item["message"] for item in failures.values() if "message" in item]
            if errors:
                status = "failed"
            elif pending:
                status = "pending"
            elif failures:
                status = (
                    "refreshing" if all(item["reason"] == "refreshing" for item in failures.values())
                    else "stale"
                )
            else:
                status = "active"
            result.append({
                "name": name, "definition": definition, "status": status,
                "active_plan": active_plan, "freshness": spec["freshness"],
                "error": error or "\n".join(dict.fromkeys(errors)) or None,
                "stale": bool(failures), "failures": failures,
                "warnings": _warnings(report[name]),
                "instances": items,
            })
        return result

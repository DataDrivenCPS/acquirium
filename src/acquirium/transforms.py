"""Compile transform declarations into complete Escapement plans and keep them current.

Acquirium owns declarations and RDF discovery. Escapement owns validation,
execution, history, publication, and recovery of accepted computation.

A declaration names a calculation class, its input selections, and, for a
transform with ``for_each``, a scope selection. Compilation runs every
selection against the graph:

1. The scope selection enumerates the transform's instances, one per distinct
   scope URI, whether or not their inputs match anything yet. A transform
   without ``for_each`` has one instance, keyed by its name, unless its port
   replaces its input, as a canonical transform's does: then it has one per
   measurement that input matches.
2. Each input row binds a stream to the instance whose scope the row names.
   A row without a scope (a named stream, or any input of an unscoped
   transform) binds to every instance.
3. Canonical chains are resolved, so an input that follows canonical reads
   the last stage of each logical measurement (``replacements``).
4. Each instance is checked for readiness: an ordinary input must bind
   exactly one stream and a collection at least one. A waiting or ambiguous
   instance is left out of the plan, and so are instances that read its
   outputs, until the graph resolves the match.

``Transforms`` holds the adopted declarations and plan. ``apply`` installs the
whole configured set, as ``acquirium reload`` does; ``refresh`` recompiles
the same set when the graph changes. Both install through one engine
activation, and the adopted state changes only once that plan publishes.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field, replace
import functools
from graphlib import CycleError, TopologicalSorter
from hashlib import sha256
import json
import logging

from acquirium.internals._log import StartupProgress, progress
from uuid import uuid4
from pathlib import Path
from threading import RLock
from time import monotonic
from typing import Any, Mapping

from acquirium.transform_spec import (
    FixedBucket, Pointwise, PythonFunction, Rolling, WindowShape, duration, is_simple_name,
)
from escapement import Receipt, Timeout
from rdflib import Graph, Literal, RDF, RDFS, URIRef

from acquirium import replacements
from acquirium.fingerprint import fingerprint
from acquirium.function_runtime import runtime_manifest
from acquirium.functions import RESERVED_COLUMNS
from acquirium.internals.atomic_file import canonical_json, is_sha256
from acquirium.internals.models import compute_stream_uri, looks_like_uri
from acquirium.Storage.graph_registry import DERIVED_SOURCE_PREFIX
from acquirium.Storage.values import normalize_value_kind
from acquirium.internals.internals_namespaces import (
    ACQUIRIUM_SOURCE_ID,
    ACQUIRIUM_REF_NAME,
    ACQUIRIUM_VALUE_KIND,
    HAS_EXTERNAL_REFERENCE,
    HAS_UNIT,
    HAS_QUANTITY_KIND,
    VIRTUAL_POINT,
    PRODUCED_BY,
    OUTPUT_PORT,
    OUTPUT_SCOPE,
    S223,
)




def _digest(value):
    return sha256(canonical_json(value).encode()).hexdigest()


def _pinned(runtime, bundle):
    """Whether the interpreter, adapters and distributions a wrapper
    recorded are still the ones installed."""
    try:
        # A retained file still executes all its top-level imports on a
        # cold worker, even those unrelated to this entry point.
        runtime_manifest(bundle.dependencies)
        return runtime_manifest(runtime["distributions"]) == runtime
    except ValueError:
        # A distribution it pins is no longer installed.
        return False


@dataclass(frozen=True)
class Selection:
    """One compiled input or scope query: the SPARQL and the columns that matter.

    ``aq.Transform`` and ``aq.CanonicalTransform`` build these from query-DSL
    inputs, named streams, and upstream outputs. Each result row binds the
    stream in ``stream`` to the instance whose scope URI is in ``scope``; with
    no scope column, the row binds to every instance. ``aliases`` pairs each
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
    # A canonical transform's unit: the worker converts each stream's values to it.
    target_unit: str | None = None
    # Never bind this transform's own outputs; set to the declaring transform.
    exclude_transform: str | None = None
    # A direct output reference reads exactly this transform's port.
    upstream: str | None = None
    upstream_port: str | None = None
    # Which stage each selected measurement binds: "canonical" (the chain's
    # final stage), "raw" (its original stream) or "exact" (the stage the
    # query matched). Unset means canonical, except for a direct output
    # reference, which pins its stage; see replacements.input_view.
    view: str | None = None
    # The transforms whose candidate output metadata the query sees beside the
    # plant graph: those its measurements name with transform=.
    depends_on: tuple[str, ...] = ()


def output_query(transform, port):
    """The query a direct output reference records: one transform port, by scope."""
    return f"""
            SELECT * WHERE {{
                ?point <{PRODUCED_BY}> {Literal(transform).n3()} ;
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
    """A measurement a transform derives: one value per window and instance.

    The port name is its key in ``outputs`` and in ``calculate``'s result.
    ``value_kind="text"`` declares a port whose calculation returns strings.
    """

    unit: str | None = None
    quantity_kind: str | None = None
    label: str | None = None
    value_kind: str = "numeric"

    def __post_init__(self):
        if self.value_kind != normalize_value_kind(self.value_kind):
            raise ValueError("output value_kind must be 'numeric' or 'text'")


@dataclass(frozen=True)
class Replacement:
    """A port that continues the measurement one of its transform's inputs reads,
    as an ``aq.CanonicalTransform``'s single port does.

    The quantity kind and value kind come from the replaced stream, and so
    does the unit unless ``unit`` names a compatible one.
    """

    of: str
    unit: str | None = None
    label: str | None = None


# The single input and port of every canonical.
CANONICAL_INPUT = "measurement"
CANONICAL_PORT = "canonical"


def _json_parameters(values, what):
    if not isinstance(values, Mapping) or any(not isinstance(key, str) or not key for key in values):
        raise ValueError(f"{what} map names to values")
    try:
        canonical_json(dict(values))
    except (TypeError, ValueError) as error:
        raise ValueError(f"{what} values must be JSON") from error
    return dict(values)


def _check_selection(selection, what):
    if not isinstance(selection, Selection):
        raise ValueError(f"{what} must be a Selection")
    if selection.view is not None and selection.view not in replacements.QUERY_VIEWS:
        raise ValueError("selection view must be 'canonical', 'raw' or 'exact'")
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
class BindingSpec:
    """Everything the graph compiler needs, without executable code.

    A trial sends only this part of the declaration. Only a Declaration
    with a captured PythonFunction can reach plan activation.

    ``inputs`` maps each input label to its selection, and ``collections``
    lists the labels that accept more than one stream. ``active_from`` and
    ``active_until`` bound, in UTC nanoseconds, the window anchors every
    instance evaluates, and ``scope_active`` overrides either bound per
    scope URI (see ``active``). A transform with ``scope``
    (its ``for_each``) has one instance per scope URI; ``attach`` hangs its
    outputs on that scope entity with ``s223:hasProperty``. A scope that is
    a measurement point is not attached to: every output names its scope
    with ``acq:outputScope`` either way.
    """

    name: str
    inputs: Mapping[str, Selection]
    outputs: Mapping[str, Output | Replacement]
    window: Pointwise | FixedBucket | Rolling
    # The for_each query of a scoped transform; None for one instance.
    scope: Selection | None = None
    collections: tuple[str, ...] = ()
    # Constants for every instance, and per-scope overrides keyed by scope URI.
    parameters: Mapping[str, Any] = field(default_factory=dict)
    scope_parameters: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    attach: bool = False
    # Escapement's activity bounds, [active_from, active_until) in UTC
    # nanoseconds, and per-scope overrides of either; None is unbounded.
    active_from: int | None = None
    active_until: int | None = None
    scope_active: Mapping[str, Mapping[str, int | None]] = field(default_factory=dict)

    def __post_init__(self):
        if not is_simple_name(self.name) or not self.outputs:
            raise ValueError(
                "transforms require a simple name (letters, digits, _, ., -) and declared outputs"
            )
        if not isinstance(self.window, (Pointwise, FixedBucket, Rolling)):
            raise ValueError("window must be aq.Pointwise(), aq.FixedBucket(...) or aq.Rolling(...)")
        if not isinstance(self.inputs, Mapping) or not self.inputs:
            raise ValueError("a transform declares at least one input")
        for label, selection in self.inputs.items():
            if not isinstance(label, str) or not label:
                raise ValueError("input labels must be nonempty strings")
            _check_selection(selection, f"input {label!r}")
        if set(self.collections) - set(self.inputs) or len(set(self.collections)) != len(self.collections):
            raise ValueError("collections must name distinct declared inputs")
        if any(not isinstance(key, str) or not key for key in self.outputs):
            raise ValueError("output port names must be nonempty")
        if any(not isinstance(spec, (Output, Replacement)) for spec in self.outputs.values()):
            raise ValueError("each transform output is an aq.Output or a Replacement")
        replaced = [spec.of for spec in self.outputs.values() if isinstance(spec, Replacement)]
        if replaced:
            # A replacement continues one stream per instance, in step with it.
            if (len(self.inputs) != 1 or len(self.outputs) != 1 or replaced != list(self.inputs)
                    or self.collections):
                raise ValueError("a replacement port replaces its transform's one input, which is not a collection")
            if self.scope is not None:
                raise ValueError("a replacement port cannot use sequential calculations or for_each")
        if not isinstance(self.attach, bool):
            raise ValueError("attach is True or False")
        if self.attach and self.scope is None:
            raise ValueError("a transform attaches its outputs only to a for_each scope")
        if self.scope is not None:
            _check_selection(self.scope, "for_each")
            if self.scope.scope is None:
                raise ValueError("a for_each selection names its scope column")
        _json_parameters(self.parameters, "parameters")
        if not isinstance(self.scope_parameters, Mapping):
            raise ValueError("scope_parameters map scope URIs to parameters")
        for scope, values in self.scope_parameters.items():
            _json_parameters(values, f"scope_parameters[{scope!r}]")
        WindowShape.of(self.window)
        self._check_active()

    def _check_active(self):
        """Refuse bounds that are not absolute nanoseconds, or that leave an
        instance no anchors, before anything is compiled or activated."""
        def check(value, what):
            if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
                raise ValueError(f"transform {self.name!r}: {what} is UTC nanoseconds or None")
        check(self.active_from, "active_from")
        check(self.active_until, "active_until")
        if not isinstance(self.scope_active, Mapping):
            raise ValueError("scope_active maps scope URIs to active_from and active_until")
        for scope, bounds in self.scope_active.items():
            if not isinstance(bounds, Mapping) or not set(bounds) <= _ACTIVE_KEYS:
                raise ValueError(f"scope_active[{scope!r}] sets only active_from and active_until")
            for key, value in bounds.items():
                check(value, f"scope_active[{scope!r}][{key!r}]")
        if self.claimed() and (self.active_from is not None or self.active_until is not None
                               or self.scope_active):
            # A replacement stands in for its input for every reader; bounds
            # would hide the measurement outside them.
            raise ValueError(f"transform {self.name!r}: a replacement port cannot take active bounds")
        for scope in (None, *self.scope_active):
            start, end = self.active(scope)
            if start is not None and end is not None and end <= start:
                where = "" if scope is None else f" for scope {scope!r}"
                raise ValueError(
                    f"transform {self.name!r}: active_until must be after active_from{where}")

    def active(self, scope):
        """The resolved ``(active_from, active_until)`` of the instance for
        ``scope``: each bound from its ``scope_active`` override if it sets
        one, else the transform's."""
        override = self.scope_active.get(scope, {}) if scope is not None else {}
        return (override.get("active_from", self.active_from),
                override.get("active_until", self.active_until))

    def claimed(self):
        """Each replacement port, mapped to the input it replaces."""
        return {port: spec.of for port, spec in self.outputs.items() if isinstance(spec, Replacement)}

    def to_dict(self):
        """The JSON form a client sends and the plan annotation stores."""
        return dict(
            name=self.name,
            scope=None if self.scope is None else _selection_dict(self.scope),
            inputs=[{"input": label, "collection": label in self.collections, **_selection_dict(selection)}
                    for label, selection in self.inputs.items()],
            outputs={port: {"replaces": spec.of, "unit": spec.unit, "label": spec.label}
                     if isinstance(spec, Replacement) else asdict(spec)
                     for port, spec in self.outputs.items()},
            window=self.window.to_dict(),
            parameters=dict(self.parameters),
            scope_parameters={str(scope): dict(values) for scope, values in self.scope_parameters.items()},
            attach=self.attach,
            # Omitted when unbounded, so stored declarations keep their form.
            **({"active_from": self.active_from} if self.active_from is not None else {}),
            **({"active_until": self.active_until} if self.active_until is not None else {}),
            **({"scope_active": {str(scope): dict(bounds) for scope, bounds in self.scope_active.items()}}
               if self.scope_active else {}),
        )

    @classmethod
    def from_dict(cls, data):
        """Read the ``to_dict`` form back, validating it."""
        return cls(**cls._fields(data))

    @staticmethod
    def _fields(data):
        """Parse the common binding fields of a trial or a stored declaration."""
        required = {"name", "scope", "inputs", "outputs", "window",
                    "parameters", "scope_parameters", "attach"}
        optional = {"active_from", "active_until", "scope_active"}
        if not isinstance(data, Mapping) or not required <= set(data) <= required | optional:
            raise ValueError(f"transform fields must be {sorted(required)}, "
                             f"and optionally {sorted(optional)}")
        inputs, collections = {}, []
        for item in data["inputs"]:
            item = dict(item)
            label = item.pop("input")
            if item.pop("collection"):
                collections.append(label)
            if label in inputs:
                raise ValueError(f"input {label!r} is declared twice")
            inputs[label] = _selection_from_dict(item)
        return dict(
            name=data["name"],
            inputs=inputs,
            outputs={key: _output_from_dict(item) for key, item in data["outputs"].items()},
            window=_window_from_dict(data["window"]),
            scope=None if data["scope"] is None else _selection_from_dict(data["scope"]),
            collections=tuple(collections),
            parameters=data["parameters"],
            scope_parameters=data["scope_parameters"],
            attach=data["attach"],
            active_from=data.get("active_from"),
            active_until=data.get("active_until"),
            scope_active=data.get("scope_active", {}),
        )


@dataclass(frozen=True, kw_only=True)
class Declaration(BindingSpec):
    """A deployable transform, stored in the plan alongside its compiled bindings."""

    function: PythonFunction

    def __post_init__(self):
        super().__post_init__()
        if not isinstance(self.function, PythonFunction):
            raise ValueError(f"transform {self.name!r} requires a PythonFunction")
        self.function.to_dict()
        if self.function.sequential and self.claimed():
            raise ValueError("a replacement port cannot use sequential calculations or for_each")

    def to_dict(self):
        """Include the captured function in deployment previews and installations."""
        return {**super().to_dict(), "function": self.function.to_dict()}

    @classmethod
    def from_dict(cls, data):
        """Require a captured calculation even when the bindings alone are valid."""
        if not isinstance(data, Mapping) or "function" not in data:
            raise ValueError("transform declaration requires a function")
        fields = dict(data)
        function = PythonFunction.from_dict(fields.pop("function"))
        return cls(**cls._fields(fields), function=function)


_ACTIVE_KEYS = {"active_from", "active_until"}


def _active_fields(declaration, scope):
    """An instance's resolved bounds as plan and report fields, omitting
    each unbounded end."""
    bounds = dict(zip(("active_from", "active_until"), declaration.active(scope)))
    return {key: value for key, value in bounds.items() if value is not None}


def _output_from_dict(item):
    if "replaces" in item:
        return Replacement(of=item["replaces"], unit=item.get("unit"), label=item.get("label"))
    return Output(**item)


def _scoped(declarations, name):
    """Whether a transform has one instance per scope URI.

    A transform with ``for_each`` is scoped by it. A transform whose port replaces its
    input, as a canonical's does, continues each stream it reads, so it
    takes that input's scopes: one per measurement its query matches, or one
    per upstream instance. Any other transform has one instance.
    """
    declaration = declarations[name]
    if declaration.scope is not None:
        return True
    if not declaration.claimed():
        return False
    (selection,) = declaration.inputs.values()
    return _scoped(declarations, selection.upstream) if selection.upstream else True


def _ports(outputs):
    """Value kinds the calculation adapter enforces. Replacements accept both."""
    return {port: None if isinstance(spec, Replacement) else spec.value_kind
            for port, spec in sorted(outputs.items())}


def _roles(declaration):
    """What the worker needs to build each input frame: collection or not, and its aliases."""
    return {label: {"collection": label in declaration.collections,
                    "aliases": [alias for alias, _ in selection.aliases]}
            for label, selection in declaration.inputs.items()}


def _output_records(declaration, instances, resolved):
    """One record per output stream of a transform's instances, as the plan
    annotation stores them and ``output_graph`` and the stream catalog read
    them.

    A record holds the stream, its scope and port, its unit, quantity kind,
    value kind and label, and whether it attaches to the scope entity. A
    replacement takes its unit, quantity kind and value kind from
    ``resolved``, the metadata it inherited, and is not attached to
    anything: reads and queries of the measurement it replaces reach it.
    """
    records = []
    for instance in instances:
        scope = instance["key"]
        for port, spec in sorted(declaration.outputs.items()):
            stream = instance["outputs"][port]
            if isinstance(spec, Replacement):
                inherited = resolved.get(stream) or {}
                unit, quantity_kind = inherited.get("unit"), inherited.get("quantity_kind")
                value_kind, attach = inherited.get("value_kind", "numeric"), False
            else:
                unit, quantity_kind = spec.unit, spec.quantity_kind
                value_kind, attach = spec.value_kind, declaration.attach
            if attach and not looks_like_uri(scope):
                raise ValueError(
                    f"transform {declaration.name!r} attaches outputs to its scope, so scope {scope!r} must be a URI"
                )
            records.append({
                "stream": stream, "scope": scope, "port": port,
                "unit": unit and str(unit), "quantity_kind": quantity_kind and str(quantity_kind),
                "value_kind": value_kind, "label": spec.label or f"{declaration.name} {port}",
                "attach": attach,
            })
    return records


def output_point(stream):
    """The virtual point of a transform output stream."""
    return f"{stream}__point"


def output_graph(name, records):
    """Materialize candidate outputs only for selections that read them."""
    graph = Graph()
    for triple in _output_triples(name, records):
        graph.add(triple)
    return graph


def _output_triples(name, records):
    """The graph metadata of transform ``name``'s output records.

    Each stream names its source and value kind, and its point names the
    transform, port and scope (``acq:outputScope``), with the unit and quantity
    kind it has. A record that attaches also hangs the point on its scope
    entity with ``s223:hasProperty``.
    """
    for record in progress(records, f"Projecting outputs of {name}"):
        ref, point = URIRef(record["stream"]), URIRef(output_point(record["stream"]))
        scope, unit, quantity_kind = record["scope"], record["unit"], record["quantity_kind"]
        yield (ref, ACQUIRIUM_SOURCE_ID, Literal(_source_id(name)))
        yield (ref, ACQUIRIUM_REF_NAME, Literal(canonical_json([scope, record["port"]])))
        yield (ref, ACQUIRIUM_VALUE_KIND, Literal(record["value_kind"]))
        yield (point, RDF.type, VIRTUAL_POINT)
        yield (point, RDF.type, S223.Property)
        if record["value_kind"] == "numeric" and unit and quantity_kind:
            yield (point, RDF.type, S223.QuantifiableProperty)
        yield (point, HAS_EXTERNAL_REFERENCE, ref)
        yield (point, PRODUCED_BY, Literal(name))
        yield (point, OUTPUT_PORT, Literal(record["port"]))
        yield (point, OUTPUT_SCOPE, URIRef(scope) if looks_like_uri(scope) else Literal(scope))
        if record["attach"]:
            yield (URIRef(scope), S223.hasProperty, point)
        yield (point, RDFS.label, Literal(record["label"]))
        if unit:
            yield (point, HAS_UNIT, URIRef(unit))
        if quantity_kind:
            yield (point, HAS_QUANTITY_KIND, URIRef(quantity_kind))


def output_reference(transform: str, scope: str, port: str) -> str:
    """The stream a transform instance publishes ``port`` to."""
    return str(compute_stream_uri(_source_id(transform), canonical_json([scope, port])))


# A transform's operators are "<transform>:<scope digest>", one per installed instance.
def _operator_id(transform: str, scope: str) -> str:
    return f"{transform}:{_digest(scope)}"


def _definition(transform) -> Declaration:
    """A transform's declaration, from an ``aq.Transform`` or
    ``aq.CanonicalTransform``, a ``Declaration``, or the dict form a client sends."""
    if isinstance(transform, Declaration):
        return transform
    if hasattr(transform, "declaration"):
        return transform.declaration()
    return Declaration.from_dict(transform)


def _window_and_roles(declaration):
    """All Acquirium inputs drive and read the same span around the body."""
    shape = WindowShape.of(declaration.window)
    anchors = ({"instant": {}} if shape.step is None else
               {"grid": {"origin": shape.origin, "step": shape.step}})
    window = {"anchors": anchors, "body": "point" if shape.width == 1 else "bucket"}
    reach = {"span": {"before": shape.before, "after": shape.after}}
    roles = {label: {"reach": reach, "driving": True, "reads": "bound"} for label in declaration.inputs}
    return window, roles


def _plan_id(plan):
    return f"acquirium:{_digest(plan)}"


def _source_id(name):
    return f"{DERIVED_SOURCE_PREFIX}{name}"


@dataclass(frozen=True)
class _BindingInfo:
    """Compiler-side metadata for one bound ``(transform, instance, role, stream)``."""

    unit: str | None
    conversion: Any
    matched: dict[str, Any]


def _describe(match):
    """How a change report names one bound match: its point, else its stream."""
    return match.get("point") or match["selected"]


def binding_changes(before, after):
    """Instance, activity-bound and binding changes between two compile
    reports of one transform.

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
        bounds = [tuple(item.get(key) for key in ("active_from", "active_until"))
                  for item in (old[scope], new[scope])]
        if bounds[0] != bounds[1]:
            described = [f"[{start if start is not None else '-∞'}, {end if end is not None else '∞'})"
                         for start, end in bounds]
            changes.append({
                "scope": scope, "change": "active", "before": list(bounds[0]), "after": list(bounds[1]),
                "message": f"{scope}: active {described[0]} → {described[1]}. Windows that become "
                           "active are evaluated; results of those no longer active are retracted.",
            })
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


def _failure_status(failure):
    """Map an engine failure record to a transform status."""
    if failure is None:
        return "active"
    if "message" in failure:
        return "failed"
    reason = failure["reason"]
    return reason if reason in {"backfilling", "activating", "paused", "held"} else "stale"


def _paused_upstream(failure, paused):
    """The paused transforms, by name, among those holding an instance
    back (``failure``'s ``by``), when it is held."""
    if not failure or failure.get("reason") != "held":
        return []
    return sorted({template for template, _ in failure.get("by", ()) if template in paused})


# Escapement's reasons, in its order (``Engine.preview``).
REASONS = ("function_changed", "window_changed", "roles_changed", "parameters_changed",
           "outputs_changed", "bindings_changed", "activity_changed")


def _declared(template):
    return None if template is None else Declaration.from_dict(template["annotations"]["transform"])


def _wrapper_changes(old, new):
    """What changed in the generated wrapper between two templates of one
    transform, as preview reasons.

    The wrapper embeds the window, the input roles and the output kinds
    beside the calculation, so Escapement reports ``function_changed``
    whenever any of them changes. Only a new calculation fingerprint or
    runtime is a change of function here; the others are named for what
    they are.
    """
    if old is None or new is None:
        return set()
    was, now = _declared(old), _declared(new)
    found = set()
    old_code, new_code = old["annotations"].get("code"), new["annotations"].get("code")
    if (old_code is None or new_code is None or old_code["fingerprint"] != new_code["fingerprint"]
            or old["annotations"]["runtime"] != new["annotations"]["runtime"]):
        found.add("function_changed")
    if was.window.to_dict() != now.window.to_dict():
        found.add("window_changed")
    if _roles(was) != _roles(now):
        found.add("roles_changed")
    if was.outputs != now.outputs:
        found.add("outputs_changed")
    return found


def _reasons(reasons, wrapper):
    """Escapement's reasons for one instance, with ``function_changed``
    replaced by what changed in the wrapper. If the wrapper's change has no
    other explanation, ``function_changed`` stays."""
    found = set(reasons)
    if "function_changed" in found:
        found.discard("function_changed")
        found |= wrapper or {"function_changed"}
    return [reason for reason in REASONS if reason in found]


def _code_changes(old, new):
    """How a transform's calculation changed: the tracked definitions whose
    digests differ, as ``"file → name"``, the pinned versions that differ,
    the runtime parts that differ, and why any module is tracked whole."""
    if new is None:
        return None
    was = (old or {}).get("annotations", {})
    now = new["annotations"]
    old_code, new_code = was.get("code") or {"definitions": {}}, now["code"]
    changed = []
    # A new transform has no earlier definitions to compare with.
    for file in sorted(old_code["definitions"].keys() | new_code["definitions"].keys()) if old else ():
        a, b = old_code["definitions"].get(file, {}), new_code["definitions"].get(file, {})
        for name in sorted(a.keys() | b.keys()):
            if a.get(name) != b.get(name):
                note = "" if name in a and name in b else " (now used)" if name in b else " (no longer used)"
                changed.append(f"{file} → {name}{note}")
    old_runtime, new_runtime = was.get("runtime") or {"distributions": {}}, now["runtime"]
    versions = {
        name: [old_runtime["distributions"].get(name), new_runtime["distributions"].get(name)]
        for name in sorted(old_runtime["distributions"].keys() | new_runtime["distributions"].keys())
        if old_runtime["distributions"].get(name) != new_runtime["distributions"].get(name)
    }
    runtime = [key for key in ("interpreter", "adapter") if old and old_runtime.get(key) != new_runtime.get(key)]
    return {"fingerprint": new_code["fingerprint"], "changed": changed, "distributions": versions,
            "runtime": runtime, "widened": new_code["widened"]}


def _field_changes(old, new):
    """The transform-wide declaration fields that differ, as ``[before, after]``."""
    if old is None or new is None:
        return {}
    was, now = old["annotations"]["transform"], new["annotations"]["transform"]
    return {key: [was.get(key), now.get(key)] for key in ("window", "inputs", "outputs")
            if was.get(key) != now.get(key)}


def _instance_changes(old, new):
    """An instance's parameters and activity bounds that differ, as
    ``[before, after]``; parameters by name."""
    if old is None or new is None:
        return {}
    changes = {}
    parameters = {key: [old["parameters"].get(key), new["parameters"].get(key)]
                  for key in sorted(old["parameters"].keys() | new["parameters"].keys())
                  if old["parameters"].get(key) != new["parameters"].get(key)}
    if parameters:
        changes["parameters"] = parameters
    for key in ("active_from", "active_until"):
        if old.get(key) != new.get(key):
            changes[key] = [old.get(key), new.get(key)]
    return changes


class RevisionConflict(ValueError):
    """A graph or plan change invalidated the compiler's inputs before publication."""


class DeclarationError(ValueError):
    """A transform that cannot be installed as declared.

    ``transform`` names it. ``input`` and ``scope`` name the binding at fault
    when the error concerns one, ``expected`` states the rule it broke and
    ``remedy`` says what would fix it when the cause is clear. Raised while compiling a candidate plan, before
    anything is published, so the installed plan is unchanged. Deployment
    adds the configuration entry and source line that declared it
    (``acquirium.Server.deployment``).
    """

    def __init__(self, message, *, transform, input=None, scope=None, expected=None, remedy=None):
        super().__init__(message)
        self.transform, self.input, self.scope = transform, input, scope
        self.expected, self.remedy = expected, remedy


class AmbiguousInputs(DeclarationError):
    """Installing would leave instances whose ordinary inputs match several streams.

    The message lists every such input; the structured fields name the first.
    """


def _check_inputs(report):
    """Configuration preview and installation reject the same ambiguous bindings."""
    for name, row in sorted(report.items()):
        for item in row["instances"]:
            for label, entry in sorted(item["inputs"].items()):
                if entry["status"] == "ambiguous":
                    matches = ", ".join(sorted(map(_describe, entry["matches"])))
                    raise AmbiguousInputs(
                        f"ambiguous transform inputs: {item['scope']}: input {label!r} matches several measurements: {matches}",
                        transform=name, input=label, scope=item["scope"],
                        expected="an ordinary input matches exactly one measurement for each scope",
                        remedy=f"narrow input {label!r} so it matches one measurement for each scope, "
                               "or list it in the class's collection_inputs",
                    )


class Transforms:
    """The installed transform declarations, their compiled plan, and its reports.

    ``state`` holds the adopted declarations and plan; ``report`` holds the
    compiler's per-instance readiness for each transform. Compilation runs
    outside the semantic lock. Publication checks both the graph revision and
    the identity of the adopted state under that lock. Adoption replaces the
    state as a whole, so a compiler can safely finish reading its old plan.

    ``catalog(plan)`` builds ``(revision, payload_bytes)`` for a candidate
    plan; every install publishes the plan and catalog payload together in
    Escapement, so readers resolve streams and the plan at the same cut.
    """

    def __init__(self, core, graph, catalog, *, converter=None, lock=None, blocked=None):
        self._blocked = blocked
        self.core, self.graph, self.converter = core, graph, converter
        self.lock = lock if lock is not None else RLock()
        # A snapshot that notices new actor outputs must let their install
        # finish before it tries recompiling the previous declarations.
        self.configuration = RLock()
        self.catalog = catalog
        self._catalog_revision = None
        self._revision = -1
        self.error = None
        # The installed compilation's instances and bindings, per transform.
        self.report = {}
        # ``locations`` maps each installed transform to the configuration
        # entry it was last installed from (``Server.config.declaration_location``),
        # read back from its template annotation; None means unrecorded.
        self.state = {"transforms": {}, "plan": None, "locations": {}}
        self._pending = None

    @staticmethod
    def _source(function):
        """Read the declared source file and verify its recorded SHA-256 digest."""
        digest = function["sha256"]
        if not is_sha256(digest):
            raise ValueError("Python calculations require a SHA-256 content hash")
        try:
            code = Path(function["path"]).read_bytes()
        except OSError as error:
            raise ValueError(f"cannot read Python calculation {function['path']!r}: {error}") from error
        if sha256(code).hexdigest() != digest:
            raise ValueError(
                f"{function['path']} changed since its transform was declared; "
                "build the transform again before installing it"
            )
        return code

    def _rows(self, name, role, selection, declarations, outputs, bindings, binding_info, candidate_sources, graph):
        """The ``(scope, stream, aliases, unit, point)`` rows one selection matches.

        A scope of None binds the row to every instance of the transform.
        """
        if _direct_output(selection):
            upstream, port = selection.upstream, selection.upstream_port
            scoped = _scoped(declarations, upstream)
            if scoped and not _scoped(declarations, name):
                raise ValueError(
                    f"transform {name!r} input {role!r} reads {upstream!r}.output({port!r}), which has one "
                    "instance per scope, but this transform has no for_each; select those outputs with a "
                    "query and bind it to a collection input"
                )
            declared = declarations[upstream].outputs[port]
            rows = []
            for scope, ports in outputs[upstream].items():
                stream = ports[port]
                # A canonical stage has one binding per instance; it passes
                # on that binding's aliases and unit.
                upstream_rows = bindings.get((upstream, scope), [])
                aliases, unit = {}, declared.unit
                if len(upstream_rows) == 1:
                    first = upstream_rows[0]
                    aliases = json.loads(first["context"])["aliases"]
                    info = binding_info.get((upstream, scope, first["role"], first["stream"]))
                    unit = unit or (info.unit if info is not None else None)
                rows.append((scope if scoped else None, stream, aliases, unit, output_point(stream)))
            return rows
        result = graph.query_with_sources(selection.query, candidate_sources(selection.depends_on))
        columns = result.get("columns", [])
        if selection.stream not in columns or (selection.scope and selection.scope not in columns):
            raise ValueError("selection must return its declared stream and scope columns")
        excluded = {
            ref for ports in outputs.get(selection.exclude_transform, {}).values() for ref in ports.values()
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
        """The distinct scope URIs a transform's ``for_each`` selection enumerates."""
        selection = declaration.scope
        result = graph.query_with_sources(selection.query, candidate_sources(selection.depends_on))
        columns = result.get("columns", [])
        if selection.scope not in columns:
            raise ValueError(f"transform {name!r} for_each selection must return its scope column")
        index = columns.index(selection.scope)
        return sorted({str(row[index]) for row in result.get("rows", []) if row[index] is not None})

    def _compile(self, declarations, graph, previous_plan, blocked):
        """Resolve declared scopes and inputs against the graph into a plan.

        Transforms compile in dependency order, so a query that names another
        transform with ``transform=`` sees that transform's candidate outputs,
        and a direct output reference can link to the instances before it.
        Each binding's context holds the aliases its query row matched, which
        a collection frame shows as columns, and a canonical transform's unit
        conversion. Returns the plan of ready instances, each transform's
        output records (see ``_output_records``), and a report of every
        instance, ready or not.
        """
        dependencies = {name: set() for name in sorted(declarations)}
        for name, declaration in declarations.items():
            selections = dict(declaration.inputs)
            if declaration.scope is not None:
                selections["for_each"] = declaration.scope
            for label, selection in selections.items():
                upstream, port = selection.upstream, selection.upstream_port
                for dependency in selection.depends_on:
                    if dependency not in declarations:
                        raise DeclarationError(
                            f"transform {name!r} input {label!r} reads transform {dependency!r}, "
                            "which is not configured; list both in [[transforms]]",
                            transform=name, input=label,
                            expected="every transform an input reads is configured",
                            remedy=f"list transform {dependency!r} in [[transforms]] as well",
                        )
                    dependencies[name].add(dependency)
                if upstream is None:
                    continue
                if upstream not in declarations or port not in declarations[upstream].outputs:
                    raise DeclarationError(
                        f"transform {name!r} input {label!r} needs output {port!r} "
                        f"of transform {upstream!r}, which is not configured",
                        transform=name, input=label,
                        expected="every transform output an input reads is configured",
                        remedy=f"configure transform {upstream!r} with an output {port!r}",
                    )
                dependencies[name].add(upstream)
        try:
            order = tuple(TopologicalSorter(dependencies).static_order())
        except CycleError as error:
            cycle = error.args[1]
            raise DeclarationError(
                f"transform dependency cycle: {' -> '.join(cycle)}", transform=cycle[0],
                remedy="remove one of these inputs so no transform reads its own results",
            ) from error

        plan = {"templates": [], "instances": [], "bindings": []}
        bindings = {}
        outputs = {name: {} for name in declarations}
        metadata = {}
        instances_by_transform = {name: [] for name in declarations}
        cached_streams = {}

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
                if any(declarations[name].claimed() for name in missing):
                    cached_streams.update(
                        self._replacement_metadata(instances, bindings, declarations, graph, cached_streams)
                    )
                    resolved, _ = replacements.resolve_claims(
                        instances, bindings, declarations, cached_streams, self._compatible_units,
                    )
                for name in missing:
                    metadata[name] = output_graph(
                        name, _output_records(declarations[name], instances_by_transform[name], resolved))
            return {_source_id(name): metadata[name] for name in names}

        # Metadata per bound ``(transform, instance, role, stream)`` so rebinding
        # updates conversion, unit checks, and compile reports together.
        binding_info: dict[tuple[str, str, str, str], _BindingInfo] = {}
        for name in order:
            declaration = declarations[name]
            scoped_rows, shared_rows = {}, []
            for role, selection in declaration.inputs.items():
                conversion = (
                    self._conversions(selection.target_unit) if selection.target_unit else None
                )
                rows = self._rows(name, role, selection, declarations, outputs, bindings, binding_info,
                                  candidate_sources, graph)
                for scope, stream, aliases, unit, point in rows:
                    # A named Stream uses BIND and still matches after its
                    # registration is gone. Exclude it before readiness and
                    # canonical resolution, just like a lost query match.
                    if stream in blocked:
                        continue
                    context = {"aliases": aliases}
                    if conversion is not None:
                        if not unit or self.converter is None:
                            raise ValueError(
                                f"transform {name!r} converts to {selection.target_unit}, "
                                f"but stream {stream} has no unit"
                            )
                        context["conversion"] = conversion(unit)
                    row = {"template": name, "role": role, "stream": stream,
                           "valid_from": None, "valid_to": None, "context": canonical_json(context)}
                    info = _BindingInfo(unit, conversion, {"selected": stream, "point": point, "aliases": aliases})
                    (shared_rows if scope is None else scoped_rows.setdefault(scope, [])).append((row, info))
            if declaration.scope is not None:
                keys = self._scopes(name, declaration, candidate_sources, graph)
            elif _scoped(declarations, name):
                # A replacement: one instance per measurement its input
                # matches, or per upstream instance.
                keys = sorted(scoped_rows)
            else:
                keys = [name]
            for key in keys:
                rows, seen = [], set()
                for row, info in scoped_rows.get(key, []) + shared_rows:
                    # A query can return one stream on several rows, such as
                    # two paths to the same point; it is still one binding.
                    if (row["role"], row["stream"]) in seen:
                        continue
                    seen.add((row["role"], row["stream"]))
                    rows.append(dict(row, instance=key))
                    binding_info[(name, key, row["role"], row["stream"])] = info
                bindings[name, key] = rows
                parameters = {**declaration.parameters, **declaration.scope_parameters.get(key, {})}
                ports = {port: output_reference(name, key, port) for port in sorted(declaration.outputs)}
                outputs[name][key] = ports
                instance = {
                    "template": name, "key": key, "outputs": ports,
                    "parameters": parameters, "annotations": None,
                    **_active_fields(declaration, key),
                }
                instances_by_transform[name].append(instance)
                plan["instances"].append(instance)

        plan["instances"].sort(key=lambda row: (row["template"], row["key"]))
        if any(declaration.claimed() for declaration in declarations.values()):
            cached_streams.update(
                self._replacement_metadata(plan["instances"], bindings, declarations, graph, cached_streams)
            )
        views = replacements.input_views(declarations)

        def rebind(binding, target, metadata):
            # The input now reads the stage's unit, and a canonical's
            # conversion starts from it.
            name, role, key = binding["template"], binding["role"], binding["instance"]
            info = binding_info[(name, key, role, binding["stream"])]
            unit = metadata.get("unit") or info.unit
            binding_info[(name, key, role, target)] = _BindingInfo(unit, info.conversion, info.matched)
            if info.conversion is None or not unit:
                return dict(binding, stream=target)
            context = json.loads(binding["context"])
            context["conversion"] = info.conversion(unit)
            return dict(binding, stream=target, context=canonical_json(context))

        resolved = replacements.compile(
            plan, bindings, declarations, views, streams=cached_streams, previous_plan=previous_plan,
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
        self._check_units(declarations, plan["bindings"], binding_info)
        for name in instances_by_transform:
            instances_by_transform[name] = [row for row in instances_by_transform[name]
                                      if (row["template"], row["key"]) in installed]
        records = {name: _output_records(declaration, instances_by_transform[name], resolved)
                   for name, declaration in declarations.items()}
        report = {}
        for name in declarations:
            items = []
            for key in sorted(outputs[name]):
                status, problems = statuses.get((name, key), ("ready", {}))
                inputs = {}
                for role in declarations[name].inputs:
                    rows = [row for row in bindings[name, key] if row["role"] == role]
                    inputs[role] = {
                        "status": problems.get(role, "bound"),
                        "matches": [
                            {"stream": row["stream"], **binding_info[(name, key, role, row["stream"])].matched}
                            for row in rows
                        ],
                    }
                items.append({"scope": key, "status": status, "inputs": inputs,
                              **_active_fields(declarations[name], key)})
            report[name] = {"instances": items}
        return plan, records, report

    @staticmethod
    def _readiness(plan, bindings, declarations):
        """Find the instances that cannot run, and drop bindings to their outputs.

        An ordinary input needs exactly one stream: none leaves the instance
        waiting, several make it ambiguous. A collection waits for its first
        stream. An instance that cannot run publishes nothing, so a binding
        to its outputs is removed, which can hold back the instances reading
        them in turn. Returns ``{(transform, scope): (status, {input: problem})}``.
        """
        owner = {ref: (row["template"], row["key"]) for row in plan["instances"]
                 for ref in row["outputs"].values()}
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
                declaration = declarations[row["template"]]
                for role in declaration.inputs:
                    if counts[role] == 0:
                        problems[role] = "waiting"
                    elif counts[role] > 1 and role not in declaration.collections:
                        problems[role] = "ambiguous"
                if problems:
                    status = "ambiguous" if "ambiguous" in problems.values() else "waiting"
                    statuses[key] = (status, problems)
                    changed = True
        return statuses

    @staticmethod
    def _check_units(declarations, bindings, binding_info):
        """Refuse a collection that reads streams in different units.

        A calculation sees bare values, so one input must have one unit. A
        canonical reads each stream on its own and may convert it, so its
        input is exempt; a canonical with ``unit=`` is how streams in
        different units are normalized for a transform.
        """
        found = {}
        for row in bindings:
            name, role = row["template"], row["role"]
            if declarations[name].claimed():
                continue
            info = binding_info.get((name, row["instance"], role, row["stream"]))
            unit = info.unit if info is not None else None
            if unit:
                found.setdefault((name, row["instance"], role), {}).setdefault(unit, []).append(row["stream"])
        for (name, scope, role), by_unit in sorted(found.items()):
            if len(by_unit) > 1:
                listed = "; ".join(f"{unit}: {', '.join(sorted(set(streams)))}"
                                   for unit, streams in sorted(by_unit.items()))
                raise DeclarationError(
                    f"transform {name!r} input {role!r} reads streams in different units for {scope} ({listed}); "
                    "normalize them with an aq.CanonicalTransform that sets unit=",
                    transform=name, input=role, scope=scope,
                    expected="every stream a collection input reads has the same unit",
                    remedy="normalize the streams with an aq.CanonicalTransform that sets unit=",
                )

    def _compatible_units(self, before, after):
        """Whether a replacement may express its input's values in another unit."""
        if self.converter is None:
            raise ValueError("changing a replacement's unit needs unit conversion support")
        converter = self.converter()
        return converter.check_compatible(converter.resolve_unit(before), converter.resolve_unit(after))

    def _replacement_metadata(self, instances, bindings, declarations, graph, known=()):
        # Candidate ordinary outputs need no graph lookup; replacement outputs
        # inherit theirs in replacements.compile. Read missing source metadata
        # in one batch, without inspecting unrelated registrations.
        streams, sources = {}, set()
        for instance in instances:
            name, scope = instance["template"], instance["key"]
            declaration = declarations[name]
            claimed = declaration.claimed()
            for port, spec in declaration.outputs.items():
                if port not in claimed:
                    streams[instance["outputs"][port]] = {
                        "unit": spec.unit, "quantity_kind": spec.quantity_kind, "value_kind": spec.value_kind,
                    }
            roles = set(claimed.values())
            sources.update(row["stream"] for row in bindings[name, scope] if row["role"] in roles)
        missing = sources - streams.keys() - set(known)
        if not missing:
            return streams
        refs = " ".join(URIRef(ref).n3() for ref in sorted(missing))
        result = graph.sparql_query(f"""
            SELECT ?stream ?value_kind ?unit ?quantity_kind WHERE {{
                VALUES ?stream {{ {refs} }}
                ?stream <{ACQUIRIUM_SOURCE_ID}> ?source .
                OPTIONAL {{ ?stream <{ACQUIRIUM_VALUE_KIND}> ?value_kind . }}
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

    def _code(self, function):
        """The fingerprint manifest of a ``PythonFunction`` spec, read from
        its captured files (``acquirium.fingerprint``)."""
        return fingerprint(function, self._source)

    def _function(self, declaration, old_declaration, previous, *, redeploy=False):
        """Return ``(function, wrappers, runtime, code, bundle)`` for one transform.

        ``wrappers`` are the generated modules to hand Escapement, as
        ``publish_catalog`` takes them; ``code`` is the calculation's
        fingerprint manifest, and ``bundle`` the ``PythonFunction`` whose
        files the wrapper runs.

        An installed transform keeps its wrapper, and so its plan function,
        while its calculation and the wrapper's configuration (window,
        roles, ports) are unchanged: then nothing is rebuilt. The
        calculation is unchanged when the captured files are byte for byte
        the same, or else when their fingerprint is. An edit elsewhere in a
        shared file therefore leaves the wrapper running its earlier
        snapshot, which computes the same results, and ``bundle`` stays the
        installed one so that inspection names the files actually running.
        On reinstall (``redeploy``) the wrapper is also kept only if the
        distributions it pins still have the versions it recorded.
        """
        function = declaration.function.to_dict()
        # The worker checks each port's results against its value kind (None
        # for a replacement, which keeps numbers and text) and builds each
        # input's frame from its role.
        ports = _ports(declaration.outputs)
        roles = _roles(declaration)
        sequential = declaration.function.sequential
        window = declaration.window.to_dict()
        code = None
        if (previous is not None and old_declaration is not None
                and _roles(old_declaration) == roles
                and old_declaration.outputs == declaration.outputs
                and old_declaration.window.to_dict() == window):
            old_code = previous["annotations"].get("code")
            if old_declaration.function.identity() == declaration.function.identity():
                code = old_code or self._code(function)
                same = True
            else:
                code = self._code(function)
                same = old_code is not None and code["fingerprint"] == old_code["fingerprint"]
            if same:
                kept = (previous["definition"]["function"], [], previous["annotations"]["runtime"],
                        old_code or code, old_declaration.function)
                if not redeploy or _pinned(previous["annotations"]["runtime"], old_declaration.function):
                    return kept

        code = code or self._code(function)
        # The bundle loads every distribution its files import, so each must
        # be installed; the wrapper pins only those the calculation uses.
        runtime_manifest(function.get("dependencies", ()))
        runtime = runtime_manifest(code["distributions"])
        source = self._source(function)
        helpers = {helper["name"]: (helper["path"], self._source(helper))
                   for helper in sorted(function.get("helpers", ()), key=lambda helper: helper["name"])}
        code_text = (
            "from acquirium.function_runtime import load_calculation as __acquirium_load\n"
            f"__acquirium_calculate = __acquirium_load(globals(), {source!r}, {function['path']!r}, "
            f"{function['entrypoint']!r}, {window!r}, {ports!r}, {roles!r}, "
            f"{sequential!r}, {runtime!r}, {helpers!r})\n"
        ).encode()
        digest = sha256(code_text).hexdigest()
        module = f"aq_transform_{digest}"
        return {
            "module": module, "name": "__acquirium_calculate",
            "digest": digest,
        }, [(module, digest, f"<acquirium:{declaration.name}>", False, code_text)], runtime, code, declaration.function

    def _bindings(self, declarations, previous_plan, staged=None, removing=None):
        """Resolve trials and deployments against a single graph revision."""
        desired = {_source_id(name) for name in declarations}
        with self.graph.selection_snapshot(desired, staged[1] if staged else None) as view:
            if staged and staged[0] != view.revision:
                raise RevisionConflict("the graph changed during registration preview, retry reload")
            blocked, retired = self._blocked() if self._blocked else (set(), set())
            # A literal stream binding survives graph removal. Check only
            # retired names, including registrations staged by this reload.
            if retired:
                refs = " ".join(URIRef(ref).n3() for ref in retired)
                result = view.sparql_query(f"""
                    SELECT ?stream WHERE {{
                        VALUES ?stream {{ {refs} }}
                        ?stream <{ACQUIRIUM_SOURCE_ID}> ?source ; <{ACQUIRIUM_REF_NAME}> ?name .
                    }}""")
                blocked = blocked | (retired - {str(row[0]) for row in result["rows"]})
            if removing is not None:
                blocked = blocked | {removing}
            plan, records, report = self._compile(declarations, view, previous_plan, blocked)
            return plan, records, report, view.revision

    def trial_bindings(self, proposal):
        """Resolve a proposal at one published epoch without adopting or refreshing.

        An install can hold the semantic lock while waiting for a backfill.
        Read the declarations from the snapshot instead. The graph has no
        historical reads, so check its monotonic revision spans both the
        pin and the compilation. A racing edit invalidates the whole read.
        """
        revision = self.graph.graph_status()["source_version"]
        snapshot = self.core.engine.snapshot()
        try:
            installed = snapshot.plan()
            plan, instances = self._trial_plan(proposal, installed)
            if self.graph.graph_status()["source_version"] != revision:
                raise RevisionConflict("metadata changed while resolving the simulation, retry the request")
            return snapshot, installed, plan, instances
        finally:
            # The return value owns the pin on success. On a binding error
            # an HTTP exception can keep this frame alive past the request.
            del snapshot

    def _trial_plan(self, proposal, installed):
        """Compile a binding report against the declarations visible at the pin."""
        declarations = {row["id"]: _declared(row) for row in installed["templates"]}
        # Readers of the proposal have no part in a trial. In particular,
        # one may refer to a port the proposal removes. Deployment preview
        # still checks the complete graph and diagnoses that broken link.
        readers = defaultdict(set)
        for name, declaration in declarations.items():
            for selection in (*declaration.inputs.values(), declaration.scope):
                if selection is not None:
                    for dependency in selection.depends_on:
                        readers[dependency].add(name)
        pending = [proposal.name]
        while pending:
            for reader in readers.pop(pending.pop(), ()):
                if declarations.pop(reader, None) is not None:
                    pending.append(reader)
        declarations[proposal.name] = proposal
        plan, _, report, _ = self._bindings(declarations, installed)
        return plan, report[proposal.name]["instances"]

    def _candidate(self, declarations, *, redeploy=(), state=None, locations=None, staged=None, removing=None):
        """Return ``(plan, wrappers, revision, report)``: a candidate plan,
        the module bytes it needs (see ``_function``), the graph revision it
        was compiled at, and its compile report."""
        if state is None:
            state = self.state
        if locations is None:
            locations = state.get("locations", {})
        if not declarations:
            empty = {"templates": [], "instances": [], "bindings": []}
            return empty, [], self.graph.graph_status()["source_version"], {}
        plan, records, report, revision = self._bindings(declarations, state["plan"], staged, removing)

        old_templates = {row["id"]: row for row in (state["plan"] or {}).get("templates", [])}
        old_declarations = state["transforms"]
        wrappers = []
        for name, declaration in sorted(declarations.items()):
            try:
                function, transform_wrappers, runtime, code, bundle = self._function(
                    declaration, old_declarations.get(name), old_templates.get(name), redeploy=name in redeploy,
                )
            except (ValueError, ImportError, OSError) as error:
                # Capture, fingerprint and runtime checks: name the transform.
                if isinstance(error, DeclarationError):
                    raise
                raise DeclarationError(f"transform {name!r}: {error}", transform=name) from error
            if bundle is not declaration.function:
                # The installed wrapper is kept: record the files it runs.
                declaration = replace(declaration, function=bundle)
            wrappers += transform_wrappers
            window, roles = _window_and_roles(declaration)
            ports = sorted(declaration.outputs)
            if declaration.function.sequential:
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
                    "ports": ports,
                },
                "annotations": {
                    "transform": declaration.to_dict(),
                    "outputs": records[name],
                    "report": report[name],
                    "runtime": runtime,
                    "code": code,
                    **({"location": locations[name]} if locations.get(name) else {}),
                },
            })
        return plan, wrappers, revision, report

    def _adopt(self, plan, revision=None):
        """Project the published outputs and return the verified graph revision.

        On restart we have no compilation revision. Verify the stored quads
        before resolving bindings, even if the catalog digest still matches.
        """
        declarations, sources, report, locations = {}, {}, {}, {}
        for template in plan["templates"]:
            name, annotation = template["id"], template["annotations"]
            if not annotation or "transform" not in annotation:
                raise ValueError(f"template {name!r} has no Acquirium declaration")
            declarations[name] = Declaration.from_dict(annotation["transform"])
            locations[name] = annotation.get("location")
            sources[_source_id(name)] = _output_triples(name, annotation["outputs"])
            report[name] = annotation["report"]
        from acquirium.Server.catchup import adoption

        instances = {(row["template"], row["key"]): row for row in plan["instances"]}
        tracking = adoption(self.state, plan, instances)
        # Input readiness changes only on adoption. Every summary starts
        # from this census and visits only unfinished engine records.
        readiness = {name: Counter(item["status"] for item in row["instances"])
                     for name, row in report.items()}
        before, after = self.graph.project_transform_sources(sources)
        self.state = {"transforms": declarations, "plan": plan, "locations": locations,
                      "digest": _plan_id(plan), "instances": instances, "readiness": readiness, **tracking}
        self.report = report
        self._revision = after if revision == before else -1
        self.error = None
        return after

    def _settle(self, *, snapshot=None):
        """Adopt the pending plan once it publishes. A reader supplies its
        snapshot so adoption and inspection use the same publication cut."""
        if self._pending is None:
            return
        receipt, revision = self._pending
        if snapshot is None:
            snapshot = self.core.wait(receipt, derived=False)
        (epoch,) = self.core.engine.epochs_of([receipt])
        if epoch is None or epoch > snapshot.epoch:
            return
        self._catalog_revision = snapshot.catalog_revision
        self._adopt(snapshot.plan(), revision)
        self._pending = None

    def recover(self):
        """Adopt the published plan at startup, without waiting for requests
        accepted before the restart. While those are pending, the plan they
        may publish is adopted, and the graph recompiled against it, by the
        next change or snapshot read, which waits for them.
        """
        with self.lock:
            status = self.core.engine.status()
            snapshot = self.core.engine.snapshot()
            self._catalog_revision = snapshot.catalog_revision
            stages = StartupProgress(logging.getLogger(__name__), total=3)
            with stages.phase("Reading the published plan"):
                plan = snapshot.plan()
            with stages.phase(f"Verifying output metadata for {len(plan['instances'])} instances"):
                projected = self._adopt(plan)
            verified = self.state, projected
            if status["pending"]:
                self._pending = Receipt(status["accepted"]), None
                return
        with stages.phase("Resolving bindings and compiling installed declarations"):
            self.reconcile(verified=verified)

    def _check_candidate(self, state, revision):
        """Under the semantic lock, reject stale inputs before handing work to the driver."""
        if (self.state is not state or self._pending is not None
                or self.graph.graph_status()["source_version"] != revision):
            raise RevisionConflict("metadata or transform plan changed during compilation, retry the request")

    def _install(self, declarations, state, *, redeploy=(), strict=False, verified=None, installation=None, locations=None, wait=True):
        """Activate a changed plan and adopt it after the engine publishes it.

        ``strict`` refuses a plan that would leave an instance ambiguous,
        as installing a configuration does; a graph change only reports it.
        """
        plan, wrappers, revision, report = self._candidate(declarations, redeploy=redeploy, state=state, locations=locations)
        if strict:
            _check_inputs(report)
        with self.lock:
            self._check_candidate(state, revision)
            receipt = None
            changed = plan != state["plan"]
            catalog_revision, catalog_payload = self.catalog(plan)
            if changed or catalog_revision != self._catalog_revision:
                receipt = self.core.engine.publish_catalog(
                    uuid4().hex, catalog_payload, plan if changed else None, modules=wrappers,
                )
                self._pending = receipt, revision
                if not wait:
                    return receipt
                try:
                    # Actors need the published plan and its registrations.
                    # Direct installs also promise completed historical outputs.
                    if installation is None:
                        self._settle(snapshot=self.core.wait(receipt, built=True))
                    else:
                        self._settle()
                except Timeout:
                    # The engine owns the accepted plan. A reload can return its
                    # receipt while graph reconciliation must still report lag.
                    if strict:
                        return receipt
                    raise
            elif self._revision == revision or (
                verified is not None and verified[0] is state and verified[1] == revision
            ):
                # The candidate is identical and the graph has not changed
                # since projection. Only now is its compilation verified.
                self._revision = revision
                self.error = None
            else:
                self._adopt(plan, revision)

            if installation is not None:
                # Capture the adopted generation while publication is still
                # serialized. A later replacement cannot become our target.
                snapshot = self.core.engine.snapshot()
                sequence = receipt.sequence if receipt else snapshot.applied
                epoch, = self.core.epochs_of([sequence])
                generations = self.state["generations"]
                direct = self.state["changed"] if changed else set()
                affected = {k: v for k, v in generations.items()
                            if v != state.get("generations", {}).get(k) and k in self.state["scopes"]}
                installation.update(epoch=epoch, sequence=sequence, generations=affected,
                                    published_receipt={"sequence": sequence} if receipt else None,
                                    changed=sorted(direct & set(installation["kept"])),
                                    unchanged=sorted(set(installation["kept"]) - direct),
                                    transforms=[
                                        dict(name=name, generation=token, epoch=epoch,
                                             warnings=_warnings(self.report[name]))
                                        for name, token in sorted(generations.items())
                                    ])

    def progress(self, epoch, generations, single):
        """Check deployment identity and maintenance at the same publication."""
        from acquirium.Server.catchup import progress
        with self.lock:
            snapshot = self.core.engine.snapshot()
            self._settle(snapshot=snapshot)
            state = self.state
        return progress(snapshot, state, epoch, generations, single=single)

    def refresh(self, *, verified=None):
        """Recompile the adopted declarations when the source graph has changed."""
        try:
            with self.lock:
                self._settle()
                if self._revision == self.graph.graph_status()["source_version"]:
                    return
                state = self.state
            self._install(dict(state["transforms"]), state, verified=verified)
        except RevisionConflict:
            # A newer adoption owns the error shown by inspect.
            raise
        except Exception as error:
            with self.lock:
                self.error = f"{type(error).__name__}: {error}"
            raise

    def submit(self):
        """Recompile the adopted declarations against the graph as it is now
        and submit the plan, without waiting for its builds.

        Returns the activation's receipt, or ``None`` when the published plan
        and catalog already match the graph. A stream deletion uses this
        after removing the stream from the graph: Escapement admits the
        retirement against the pending plan, so it need not wait for the
        dependent transforms to rebuild. Errors propagate.
        """
        with self.lock:
            self._settle()
            # A deletion can block a named input even if its graph triples
            # were already gone. _install skips an unchanged publication.
            state = self.state
            return self._install(dict(state["transforms"]), state, wait=False)

    def preview_graph(self, staged, *, removing):
        """What the installed transforms would do if the graph held
        ``staged`` in place of the source graphs and ``removing`` blocked
        as it will be during deletion.

        Returns ``(plan, report, previews)``: the plan that would be
        compiled, its compile report, and ``_previews`` of every transform
        it would change, remove or expose to a change upstream. Nothing is
        published. Raises ``RevisionConflict`` if the graph or plan changed
        while compiling.
        """
        with self.lock:
            self._settle()
            state = self.state
            staged = self.graph.graph_status()["source_version"], staged
        declarations = dict(state["transforms"])
        plan, _, revision, report = self._candidate(declarations, state=state, staged=staged, removing=removing)
        with self.lock:
            self._check_candidate(state, revision)
            return plan, report, self._previews(plan, report, ()) if declarations else []

    def reconcile(self, *, verified=None) -> dict[str, str]:
        """Report compilation errors separately from an already committed graph edit."""
        try:
            self.refresh(verified=verified)
        except Exception as error:
            detail = f"{type(error).__name__}: {error}"
            logging.getLogger(__name__).warning("Transform reconciliation failed: %s", detail)
            return {"transform_reconciliation_error": detail}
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
        if self._pending is None and self._revision >= revision:
            return True
        deadline = monotonic() + timeout
        if not self.configuration.acquire(timeout=timeout):
            return False
        try:
            if not self.lock.acquire(timeout=max(0, deadline - monotonic())):
                return False
            try:
                if self._pending is None and self._revision >= revision:
                    return True
            finally:
                self.lock.release()
            try:
                self.refresh()
            except Exception:
                return False
            return self._revision >= revision
        finally:
            self.configuration.release()

    def reflects_revision(self, revision):
        """Whether the adopted plan was compiled for the requested graph view."""
        return self._revision == revision

    def _definitions(self, transforms):
        definitions = []
        for transform in transforms:
            try:
                definitions.append(_definition(transform))
            except DeclarationError:
                raise
            except ValueError as error:
                # Selections are checked as the declaration is built.
                name = getattr(transform, "name", None)
                if not isinstance(name, str):
                    raise
                raise DeclarationError(str(error), transform=name) from error
        names = [definition.name for definition in definitions]
        duplicates = sorted(name for name, count in Counter(names).items() if count > 1)
        if duplicates:
            raise ValueError(f"two declarations are named {', '.join(map(repr, duplicates))}")
        return dict(zip(names, definitions))

    def plan_digest(self):
        """The digest captured at adoption, including the initial empty state."""
        return self.state.get("digest") or _plan_id(self.state["plan"])

    def installed(self):
        """``(names, pending)``: the adopted transforms, and whether a plan
        accepted after them still awaits publication.

        Reads the adopted state without the semantic lock, which an install
        can hold while it waits for a backfill. Adoption replaces the state
        whole, so the names come from one adoption.
        """
        state, pending = self.state, self._pending
        return sorted(state["transforms"]), pending is not None

    def locations(self):
        """Each installed transform's recorded declaration location, or None
        when it was installed without one, as before locations were recorded.

        A plan accepted but not yet published is adopted first, so a
        location counts as accepted only once its plan publishes.
        """
        with self.lock:
            self._settle()
            return {name: self.state["locations"].get(name) for name in self.state["transforms"]}

    def apply(self, transforms, *, dry_run=False, background=False, locations=None, staged=None):
        """Install exactly ``transforms``, as the configuration lists them.

        Transforms not listed are removed; listed transforms whose declaration
        is unchanged keep their outputs, and each is rechecked against its
        runtime, so a pinned distribution's upgrade takes effect. Nothing
        changes if any declaration fails to compile or leaves an instance
        ambiguous. ``dry_run`` reports the differences instead: the transforms
        added, removed and kept, and each transform's instance and binding
        changes. If the plan does not publish within the engine wait, the
        accepted plan remains in the engine and is adopted once it publishes.
        Background installation returns fixed completion targets after
        publication. Direct calls wait for the historical outputs.
        """
        if staged is not None and not dry_run:
            raise ValueError("staged registrations are only valid during preview")
        declarations = self._definitions(transforms)
        with self.lock:
            self._settle()
            state = self.state
            installed = set(state["transforms"])
        summary = {
            "dry_run": dry_run,
            "added": sorted(declarations.keys() - installed),
            "removed": sorted(installed - declarations.keys()),
            "kept": sorted(declarations.keys() & installed),
        }
        if dry_run:
            return summary | {"transforms": self._preview(declarations, state, declarations, locations=locations, staged=staged, strict=True)}
        pending = self._install(declarations, state, redeploy=set(declarations), strict=True,
                                installation=summary if background else None, locations=locations)
        if pending is not None:
            return summary | {"transforms": [], "receipt": {"sequence": pending.sequence}}
        if background:
            return summary
        return summary | {"transforms": self._inspect(sorted(declarations))}

    def preview(self, transforms):
        """Preview declarations alongside the installed set without publishing a plan."""
        definitions = self._definitions(transforms)
        with self.lock:
            self._settle()
            state = self.state
        declarations = {**state["transforms"], **definitions}
        return self._preview(declarations, state, definitions)

    def _preview(self, declarations, state, names, *, locations=None, staged=None, strict=False):
        """Estimate work only if the installed plan still matches the compiler's base."""
        stages = StartupProgress(logging.getLogger(__name__), total=2)
        with stages.phase(f"Compiling preview for {len(declarations)} transforms"):
            plan, _, revision, report = self._candidate(
                declarations, redeploy=set(names), state=state, locations=locations, staged=staged,
            )
            if strict:
                _check_inputs(report)
        with stages.phase(f"Estimating work for {len(plan['instances'])} candidate instances"):
            with self.lock:
                self._check_candidate(state, revision)
                return self._previews(plan, report, names)

    def _previews(self, plan, report, names):
        """Per transform, what activating ``plan`` would do: Escapement's
        preview of each instance, with the reasons stated in Acquirium's
        terms and the old and new values behind them.

        The comparison is with the plan published at the preview's base
        epoch, the one Escapement counted against. Besides ``names``, the
        result covers every transform the activation removes, changes or
        exposes to a change upstream.
        """
        preview = self.core.engine.preview(plan)
        # Compare against the same plan the engine used to count work.
        base = self.core.engine.snapshot(preview["base"]).plan()
        work = {}
        for (template_id, key), counts in preview["instances"].items():
            work.setdefault(template_id, {})[key] = counts
        before = {row["id"]: row for row in base["templates"]}
        after = {row["id"]: row for row in plan["templates"]}
        rows = {"before": {(row["template"], row["key"]): row for row in base["instances"]},
                "after": {(row["template"], row["key"]): row for row in plan["instances"]}}
        # An unchanged reader can still receive new inputs from a changed transform.
        touched = set(names) | {
            template_id for template_id, items in work.items()
            if any(item["change"] != "unchanged" or item["may_change"] for item in items.values())
        }
        result = []
        candidate = _plan_id(plan)
        active = self.state.get("digest") or _plan_id(self.state["plan"])
        for name in sorted(touched):
            old, new = before.get(name), after.get(name)
            wrapper = _wrapper_changes(old, new)
            counts = work.get(name, {})
            # A surviving transform can lose scopes. Preserve waiting and
            # ambiguous rows and include every old output being retracted.
            items = list(report[name]["instances"]) if name in report else []
            missing = counts.keys() - {item["scope"] for item in items}
            items.extend({"scope": key, "status": "removed", "inputs": {}} for key in sorted(missing))
            instances = []
            for item in items:
                scope = item["scope"]
                entry = dict(item)
                if scope in counts:
                    found = dict(counts[scope])
                    found["reasons"] = _reasons(found["reasons"], wrapper)
                    found["affected_by"] = [{"transform": t, "scope": k} for t, k in found["affected_by"]]
                    entry["work"] = found
                    entry["changes"] = _instance_changes(rows["before"].get((name, scope)),
                                                         rows["after"].get((name, scope)))
                    # The streams its work writes or retracts, by port: the
                    # new plan's, or a removed instance's old ones.
                    row = rows["after"].get((name, scope)) or rows["before"].get((name, scope)) or {}
                    entry["outputs"] = dict(row.get("outputs", {}))
                instances.append(entry)
            result.append({
                "name": name, "dry_run": True, "plan": candidate,
                "active_plan": active, "epoch": preview["base"],
                "warnings": _warnings(report[name]) if name in report else [],
                "changes": binding_changes(self.report.get(name), report.get(name)),
                "fields": _field_changes(old, new),
                "code": _code_changes(old, new) if "function_changed" in wrapper or old is None else None,
                "within_limits": all(item["within_limits"] for item in counts.values()),
                "instances": instances,
            })
        return result

    def inspect(self, name, *, status=None, scope=None, definition=True):
        """Describe only matching scopes, keeping the overall transform status."""
        return self._inspect([name], selected_status=status, selected_scope=scope, definition=definition)[0]

    def list(self, name=None):
        """Count scopes without expanding bindings or hashing instance versions."""
        return self._inspect(None if name is None else [name], summary=True)

    def _inspect(self, names=None, *, summary=False, selected_status=None, selected_scope=None, definition=True):
        """Capture a plan and its progress together, then format outside the lock."""
        with self.lock:
            snapshot = self.core.engine.snapshot()
            self._settle(snapshot=snapshot)
            state = self.state
            declarations, plan = state["transforms"], state["plan"]
            report, pending, error = self.report, self._pending is not None, self.error
            # The registry the evaluator consults: a pause shows here once
            # its epoch has committed, ``pausing`` until work in flight has
            # published.
            paused = self.core.engine.pauses()
        names = sorted(declarations) if names is None else names
        if not names:
            return []
        for name in names:
            if name not in declarations:
                raise KeyError(name)

        selected = set(names)
        specs = {row["id"]: row["definition"] for row in plan["templates"] if row["id"] in selected}
        instances = state["instances"]
        failures_by_transform = defaultdict(dict)
        for (name, scope), failure in snapshot.behind().items():
            if name in selected:
                failures_by_transform[name][scope] = failure

        active_plan = state["digest"]
        if summary:
            target, = self.core.epochs_of([snapshot.applied])
        result = []
        for name in names:
            spec = specs[name]
            failures = failures_by_transform.get(name, {})
            errors = [item["message"] for item in failures.values() if "message" in item]
            if errors:
                status = "failed"
            elif pending:
                status = "pending"
            elif failures:
                statuses = {_failure_status(failure) for failure in failures.values()}
                status = next(iter(statuses)) if len(statuses) == 1 else "stale"
            else:
                status = "active"
            pause = paused.get(name)
            if pause is not None and not errors:
                # A failure stays the status to act on; the pause is kept
                # beside it.
                status = pause["state"]
            if summary:
                counts = state["readiness"][name].copy()
                ready = counts.pop("ready", 0)
                base = "pending" if pending else "paused" if pause else "active"
                counts[base] += ready
                for failure in failures.values():
                    reason = _failure_status(failure)
                    if reason == "failed" or not (pause or pending):
                        counts[base] -= 1
                        counts[reason] += 1
                counts = +counts  # omit zeros
                result.append(dict(name=name, status=status, epoch=snapshot.epoch,
                                   instances=sum(counts.values()), instance_statuses=dict(counts),
                                   generation=state["generations"][name], target=target,
                                   paused=pause, error=error or next(iter(errors), None),
                                   paused_upstream=sorted({t for row in failures.values()
                                                           for t in _paused_upstream(row, paused)}),
                                   active_plan=active_plan))
                continue
            items = []
            for item in report[name]["instances"]:
                scope = item["scope"]
                instance = instances.get((name, scope))
                failure = failures.get(scope)
                label = item["status"]
                if instance is not None:
                    label = _failure_status(failure)
                    if pending and label != "failed":
                        label = "pending"
                    if name in paused and not pending and label != "failed":
                        label = "paused"
                if ((selected_scope is not None and scope != selected_scope)
                        or (selected_status is not None and label != selected_status)):
                    continue
                entry = {"scope": scope, "status": label, "inputs": item["inputs"],
                         **{key: item[key] for key in _ACTIVE_KEYS if key in item}}
                if instance is not None:
                    entry.update(
                        id=_operator_id(name, scope), outputs=instance["outputs"],
                        parameters=instance["parameters"],
                        version=_digest([spec, instance["parameters"], instance["outputs"],
                                         instance["annotations"]]),
                    )
                    if failure is not None:
                        entry["failure"] = failure
                    upstream = _paused_upstream(failure, paused)
                    if upstream:
                        entry["paused_upstream"] = upstream
                items.append(entry)
            upstream = sorted({t for item in items for t in item.get("paused_upstream", ())})
            if selected_scope is not None or selected_status is not None:
                failures = {row["scope"]: row["failure"] for row in items if "failure" in row}
            result.append({
                "epoch": snapshot.epoch,
                "name": name, "status": status,
                **({"definition": declarations[name].to_dict()} if definition else {}),
                "paused": None if pause is None else {"state": pause["state"],
                                                      "since": pause["since"]},
                "paused_upstream": upstream,
                "active_plan": active_plan,
                "error": error or "\n".join(dict.fromkeys(errors)) or None,
                "stale": bool(failures), "failures": failures,
                "warnings": _warnings({"instances": items}),
                "instances": items,
            })
        return result

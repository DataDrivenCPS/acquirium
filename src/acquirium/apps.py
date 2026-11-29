"""Semantic selections compiled into complete Escapement plans.

Acquirium owns declarations and RDF discovery. Escapement owns validation,
execution, history, publication, and recovery of accepted computation.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import timedelta
import functools
from graphlib import CycleError, TopologicalSorter
from hashlib import sha256
import json
import logging
from uuid import uuid4
from pathlib import Path
from threading import RLock
from typing import Any, Mapping, Sequence
from typing import Literal as TypeLiteral

from acquirium.app_spec import (
    FixedBucket, Pointwise, PythonFunction, Rolling, duration, duration_ns, is_simple_name,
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
    OUTPUT_GROUP,
    S223,
)


_json = canonical_json


def _digest(value):
    return sha256(_json(value).encode()).hexdigest()


@dataclass(frozen=True)
class Selection:
    """One compiled input query: the SPARQL and the columns that matter.

    ``aq.App`` and ``aq.Canonical`` build these from query-DSL inputs. Each
    result row binds the stream in ``stream`` to the group in ``group`` (or
    to the app's single group when it is None), and carries ``aliases``,
    ``(alias, column)`` pairs naming the entity or point each query alias
    matched; the function's frame shows them as columns.
    """

    query: str
    stream: str = "stream"
    group: str | None = "group"
    unit: str | None = "unit"
    point_unit: str | None = None
    aliases: tuple[tuple[str, str], ...] = ()
    # A canonical's unit: the worker converts each stream's values to it.
    target_unit: str | None = None
    # Never bind this app's own outputs; set to the declaring app.
    exclude_app: str | None = None
    # A chained canonical reads exactly this app's port, group by group.
    upstream: str | None = None
    upstream_port: str | None = None
    # Which replacement stage each selected identity binds: "canonical" (the
    # chain's final stage) or "raw" (its original input). Unset means
    # "canonical", or exactly the stream selected for a direct upstream.
    view: str | None = None
    # The apps whose candidate output metadata the query sees beside the
    # plant graph: those its measurements name with app=.
    depends_on: tuple[str, ...] = ()


def output_query(app, port):
    """The query a direct upstream link records: one app port, by group."""
    return f"""
            SELECT * WHERE {{
                ?point <{PRODUCED_BY}> {Literal(app).n3()} ;
                       <{OUTPUT_PORT}> {Literal(port).n3()} ;
                       <{OUTPUT_GROUP}> ?group ;
                       <{HAS_EXTERNAL_REFERENCE}> ?stream .
            }}"""


def _direct_output(selection):
    """Whether a selection is a direct upstream link rather than a query."""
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
    """A measurement an app derives: one value per window and group.

    The port name is its key in ``outputs`` and in the function's result.
    ``value_kind="text"`` declares a port whose function returns strings.
    """

    unit: str | None = None
    quantity_kind: str | None = None
    label: str | None = None
    value_kind: str = "numeric"


@dataclass(frozen=True)
class Replacement:
    """A canonical's single port: it continues the measurement it replaces.

    The quantity kind and value kind come from the replaced stream, and so
    does the unit unless ``unit`` names a compatible one.
    """

    of: str
    unit: str | None = None
    label: str | None = None


# What an app's outputs attach to, set by its group: the group entity
# (s223:hasProperty), the group's point (only acq:outputGroup, which every
# output carries), or nothing, for aq.ALL.
ATTACHMENTS = ("entity", "point", "none")


def _input_items(inputs):
    """``(name, selection)`` pairs for a declaration's inputs mapping."""
    if not isinstance(inputs, Mapping):
        raise ValueError("app inputs map input names to selections")
    items = []
    for name, value in inputs.items():
        if not isinstance(name, str) or not name:
            raise ValueError("input names must be nonempty strings")
        selections = [value] if isinstance(value, Selection) else value
        if (not isinstance(selections, (list, tuple)) or not selections
                or any(not isinstance(item, Selection) for item in selections)):
            raise ValueError(f"input {name!r} must be a Selection or a list of them")
        items.extend((name, item) for item in selections)
    return items


def _json_parameters(values, what):
    if not isinstance(values, Mapping) or any(not isinstance(key, str) or not key for key in values):
        raise ValueError(f"{what} map names to values")
    try:
        _json(dict(values))
    except (TypeError, ValueError) as error:
        raise ValueError(f"{what} values must be JSON") from error
    return dict(values)


@dataclass(frozen=True)
class Declaration:
    """The compiler's form of an app, as the server stores and recompiles it.

    ``aq.App`` and ``aq.Canonical`` produce this form with ``to_dict``; the
    server rebuilds it with ``from_dict`` and validates it again. A
    canonical is a declaration whose one output is a ``Replacement``.
    """

    name: str
    # Each input's name keys one selection, or a list of selections that
    # feed the same input. The function's frame labels rows with the name.
    inputs: Mapping[str, Selection | Sequence[Selection]]
    outputs: Mapping[str, Output | Replacement]
    function: PythonFunction
    window: Pointwise | FixedBucket | Rolling
    freshness: TypeLiteral["synchronous", "asynchronous"] = "synchronous"
    # Constants for every group, and per-group overrides keyed by group.
    parameters: Mapping[str, Any] = field(default_factory=dict)
    group_parameters: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    attach: str = "none"

    def to_dict(self):
        if not is_simple_name(self.name) or not self.outputs:
            raise ValueError(
                "apps require a simple name (letters, digits, _, ., -) and declared outputs"
            )
        if not isinstance(self.window, (Pointwise, FixedBucket, Rolling)):
            raise ValueError("window must be aq.Pointwise(), aq.FixedBucket(...) or aq.Rolling(...)")
        if self.freshness not in ("synchronous", "asynchronous"):
            raise ValueError("app freshness must be 'synchronous' or 'asynchronous'")
        if self.attach not in ATTACHMENTS:
            raise ValueError(f"attach must be one of {ATTACHMENTS}")
        if not isinstance(self.function, PythonFunction):
            raise ValueError(f"app {self.name!r} requires a PythonFunction")
        function = self.function.to_dict()
        items = _input_items(self.inputs)
        if any(not key for key in self.outputs):
            raise ValueError("output port names must be nonempty")
        outputs = {}
        for port, spec in self.outputs.items():
            if isinstance(spec, Replacement):
                if spec.of not in self.inputs:
                    raise ValueError(f"replacement output {port!r} names unknown input {spec.of!r}")
                outputs[port] = {"replaces": spec.of, "unit": spec.unit, "label": spec.label}
            elif isinstance(spec, Output):
                if spec.value_kind != normalize_value_kind(spec.value_kind):
                    raise ValueError("output value_kind must be 'numeric' or 'text'")
                outputs[port] = asdict(spec)
            else:
                raise ValueError(f"output {port!r} must be an aq.Output")
        if any(isinstance(spec, Replacement) for spec in self.outputs.values()) and (
            len(self.outputs) != 1 or function.get("sequential")
        ):
            raise ValueError("a canonical has one output and is not sequential")
        for _, selection in items:
            if selection.view is not None and selection.view not in replacements.STORAGE_VIEWS:
                raise ValueError("selection view must be 'canonical' or 'raw'")
            for alias, _ in selection.aliases:
                if alias in RESERVED_COLUMNS:
                    raise ValueError(f"query alias {alias!r} is a reserved frame column")
        parameters = _json_parameters(self.parameters, "parameters")
        if not isinstance(self.group_parameters, Mapping):
            raise ValueError("group_parameters map groups to parameters")
        group_parameters = {
            str(group): _json_parameters(values, f"group_parameters[{group!r}]")
            for group, values in self.group_parameters.items()
        }
        window = self.window.to_dict()
        if any(value % 1000 for key, value in window.items() if key.endswith("_ns")):
            raise ValueError("app windows must have microsecond precision")
        return dict(
            name=self.name,
            inputs=[{"input": name, **_selection_dict(selection)} for name, selection in items],
            outputs=outputs,
            function=function,
            window=window,
            freshness=self.freshness,
            parameters=parameters,
            group_parameters=group_parameters,
            attach=self.attach,
        )

    @classmethod
    def from_dict(cls, data):
        required = {"name", "inputs", "outputs", "function", "window", "freshness",
                    "parameters", "group_parameters", "attach"}
        if not isinstance(data, Mapping) or set(data) != required:
            raise ValueError(f"app fields must be {sorted(required)}")
        window = data["window"]
        if window["kind"] == "pointwise":
            value = Pointwise()
        elif window["kind"] == "fixed":
            value = FixedBucket(duration(window["width_ns"]), window.get("origin_ns", 0))
        elif window["kind"] == "rolling":
            value = Rolling(
                duration(window["lookback_ns"]),
                duration(window["step_ns"]),
                duration(window.get("lookahead_ns", 0)),
                window.get("origin_ns", 0),
            )
        else:
            raise ValueError("only pointwise, fixed-bucket and rolling windows are supported")
        inputs = {}
        for item in data["inputs"]:
            item = dict(item)
            name = item.pop("input")
            inputs.setdefault(name, []).append(_selection_from_dict(item))
        declaration = cls(
            data["name"],
            {name: items[0] if len(items) == 1 else items for name, items in inputs.items()},
            {key: _output_from_dict(item) for key, item in data["outputs"].items()},
            PythonFunction.from_dict(data["function"]),
            value,
            freshness=data["freshness"],
            parameters=data["parameters"],
            group_parameters=data["group_parameters"],
            attach=data["attach"],
        )
        declaration.to_dict()
        return declaration

    def input_items(self):
        """``(name, selection)`` pairs, one per selection."""
        return _input_items(self.inputs)


def _output_from_dict(item):
    if "replaces" in item:
        return Replacement(of=item["replaces"], unit=item.get("unit"), label=item.get("label"))
    return Output(**item)


def _output_metadata(rdf, name, group, port, reference, spec, attach, resolved=None):
    """Graph metadata for one output stream and its point.

    Every output point names its app, port and group (``acq:outputGroup``).
    An app grouped by entity also attaches it to that entity; see
    ``ATTACHMENTS``. A replacement's point carries the unit, quantity kind
    and value kind it inherited, and is not attached to anything: reads and
    queries of the measurement it replaces already reach it.
    """
    if isinstance(spec, Replacement):
        resolved = resolved or {}
        unit, quantity_kind = resolved.get("unit"), resolved.get("quantity_kind")
        value_kind, on_group = resolved.get("value_kind", "numeric"), False
    else:
        unit, quantity_kind = spec.unit, spec.quantity_kind
        value_kind, on_group = spec.value_kind, attach == "entity"
    ref, point = URIRef(reference), URIRef(f"{reference}__point")
    rdf.add((ref, ACQUIRIUM_SOURCE_ID, Literal(_source_id(name))))
    rdf.add((ref, ACQUIRIUM_REF_NAME, Literal(_json([group, port]))))
    rdf.add((ref, ACQUIRIUM_VALUE_KIND, Literal(value_kind)))
    rdf.add((point, RDF.type, VIRTUAL_POINT))
    rdf.add((point, RDF.type, S223.Property))
    if value_kind == "numeric" and unit and quantity_kind:
        rdf.add((point, RDF.type, S223.QuantifiableProperty))
    rdf.add((point, HAS_EXTERNAL_REFERENCE, ref))
    rdf.add((point, PRODUCED_BY, Literal(name)))
    rdf.add((point, OUTPUT_PORT, Literal(port)))
    rdf.add((point, OUTPUT_GROUP, URIRef(group) if looks_like_uri(group) else Literal(group)))
    if on_group:
        if not looks_like_uri(group):
            raise ValueError(f"app {name!r} attaches outputs to its group, so group {group!r} must be a URI")
        rdf.add((URIRef(group), S223.hasProperty, point))
    rdf.add((point, RDFS.label, Literal(spec.label or f"{name} {port}")))
    if unit:
        rdf.add((point, HAS_UNIT, URIRef(unit)))
    if quantity_kind:
        rdf.add((point, HAS_QUANTITY_KIND, URIRef(quantity_kind)))


def _warnings(report):
    # An empty selection is valid (e.g. before a driver registers its streams)
    # but is usually a typo, so report it instead of failing.
    return [
        f"input {role!r} matches no streams"
        for role, count in sorted(report["matches"].items())
        if not count
    ]


def output_reference(app: str, group: str, port: str) -> str:
    return str(compute_stream_uri(_source_id(app), _json([group, port])))


# An app's operators are "<app>:<group digest>", one per selected group.
def _operator_id(app: str, group: str) -> str:
    return f"{app}:{_digest(group)}"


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


class Apps:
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
        # Streams matched and groups skipped per app and input by the
        # installed compilation.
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
            raise ValueError("Python functions require a SHA-256 content hash")
        code = self._modules.get(digest)
        if code is None:
            try:
                code = Path(function["path"]).read_bytes()
            except OSError as error:
                raise ValueError(f"cannot read Python calculation {function['path']!r}: {error}") from error
            if sha256(code).hexdigest() != digest:
                raise ValueError(
                    f"{function['path']} changed since its app was declared; "
                    "declare the app again before deploying"
                )
        return code

    def _compile(self, declarations, apps, graph):
        """Resolve declared inputs against the graph and build concrete instances and bindings.

        Apps compile in dependency order, so a query that names another app
        with ``app=`` sees that app's candidate outputs, and a chained
        canonical can link to the stage before it. Each binding's context
        holds the aliases its query row matched, which the worker turns into
        frame columns, and a canonical's unit conversion.
        """
        dependencies = {name: set() for name in sorted(declarations)}
        for name, declaration in declarations.items():
            for item in declaration["inputs"]:
                upstream, port = item.get("upstream"), item.get("upstream_port")
                for dependency in item.get("depends_on", ()):
                    if dependency not in declarations:
                        raise ValueError(
                            f"app {name!r} input {item['input']!r} reads app {dependency!r}, "
                            "which is not deployed; deploy them together"
                        )
                    dependencies[name].add(dependency)
                if upstream is None:
                    continue
                if port not in declarations.get(upstream, {}).get("outputs", {}):
                    raise ValueError(
                        f"app {name!r} input {item['input']!r} needs output {port!r} "
                        f"of app {upstream!r}, which is not deployed"
                    )
                dependencies[name].add(upstream)
        try:
            order = tuple(TopologicalSorter(dependencies).static_order())
        except CycleError as error:
            raise ValueError(f"app dependency cycle: {' -> '.join(error.args[1])}") from error

        plan = {"templates": [], "instances": [], "bindings": []}
        bindings, matches = {}, {}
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
        # can convert from, and report, the unit it ends up reading.
        selected, units = {}, {}
        for name in order:
            app = apps[name]
            groups = {}
            matches[name] = {}
            for role, selection in app.input_items():
                conversion = (
                    self._conversions(selection.target_unit) if selection.target_unit else None
                )
                matches[name].setdefault(role, 0)
                direct = _direct_output(selection)
                if direct:
                    # A chained canonical reads the stage before it, group by
                    # group, and sees the aliases that stage's query matched.
                    rows = []
                    declared = declarations[selection.upstream]["outputs"][selection.upstream_port]
                    for group, ports in outputs[selection.upstream].items():
                        stream = ports[selection.upstream_port]
                        # A canonical stage has one binding per group; it
                        # passes on that binding's aliases and unit.
                        upstream = bindings[selection.upstream, group]
                        aliases, unit = {}, declared.get("unit")
                        if len(upstream) == 1:
                            aliases = json.loads(upstream[0]["context"])["aliases"]
                            unit = unit or units.get(
                                (selection.upstream, upstream[0]["role"], upstream[0]["stream"]))
                        rows.append((group, stream, aliases, unit))
                else:
                    result = graph.scoped_query(
                        selection.query, candidate_sources(selection.depends_on),
                    )
                    columns = result.get("columns", [])
                    if selection.stream not in columns or (
                        selection.group and selection.group not in columns
                    ):
                        raise ValueError("selection must return its declared stream and group columns")
                    excluded = {
                        ref for ports in outputs.get(selection.exclude_app, {}).values()
                        for ref in ports.values()
                    }
                    rows = []
                    for values in result.get("rows", []):
                        row = dict(zip(columns, values))
                        stream = row[selection.stream]
                        # Rows of another measurement's UNION branch, such
                        # as the point a chained measurement starts from.
                        if stream is None or str(stream) in excluded:
                            continue
                        group = row.get(selection.group) if selection.group else name
                        if not stream or not group:
                            raise ValueError("selected stream/group must be bound")
                        aliases = {alias: str(row[column]) for alias, column in selection.aliases
                                   if row.get(column) is not None}
                        unit = row.get(selection.unit) if selection.unit else None
                        unit = unit or (row.get(selection.point_unit) if selection.point_unit else None)
                        rows.append((str(group), str(stream), aliases, unit and str(unit)))
                for group, stream, aliases, unit in rows:
                    context = {"aliases": aliases}
                    if conversion is not None:
                        if not unit or self.converter is None:
                            raise ValueError(
                                f"app {name!r} converts to {selection.target_unit}, "
                                f"but stream {stream} has no unit"
                            )
                        context["conversion"] = conversion(unit)
                    groups.setdefault(group, []).append({
                        "template": name, "instance": group, "role": role, "stream": stream,
                        "valid_from": None, "valid_to": None, "context": _json(context),
                    })
                    selected.setdefault((name, group, role, stream), conversion)
                    units[name, role, stream] = unit
                    matches[name][role] += 1
            declaration = declarations[name]
            for group, rows in sorted(groups.items()):
                bindings[name, group] = rows
                group_parameters = {**declaration["parameters"],
                                    **declaration["group_parameters"].get(group, {})}
                ports = {port: output_reference(name, group, port) for port in sorted(app.outputs)}
                outputs[name][group] = ports
                instance = {
                    "template": name, "key": group,
                    "outputs": ports,
                    "parameters": group_parameters, "annotations": None,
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
            name, role = binding["template"], binding["role"]
            unit = metadata.get("unit") or units.get((name, role, binding["stream"]))
            units[name, role, target] = unit
            conversion = selected[(name, binding["instance"], role, binding["stream"])]
            if conversion is None or not unit:
                return dict(binding, stream=target)
            context = json.loads(binding["context"])
            context["conversion"] = conversion(unit)
            return dict(binding, stream=target, context=_json(context))

        resolved = replacements.compile(
            plan, bindings, declarations, views, streams=streams, previous_plan=self.state["plan"],
            compatible=self._compatible_units, rebind=rebind,
        )
        # Semantic selections are unbounded, so all bindings share the same span.
        plan["bindings"] = sorted(
            (row for rows in bindings.values() for row in rows),
            key=lambda row: (row["template"], row["instance"], row["role"], row["stream"], row["context"]),
        )
        self._check_units(declarations, plan["bindings"], units)
        bound = Counter((row["template"], row["role"]) for row in plan["bindings"])
        # An input that follows replacements counts each identity once,
        # however many of its stages the query matched.
        for (name, role), view in views.items():
            if view != "stored":
                matches[name][role] = bound[(name, role)]
        metadata = {
            name: self._output_graph(app, instances_by_app[name], resolved) for name, app in apps.items()
        }
        report = {name: {"matches": matches[name]} for name in matches}
        return plan, metadata, report

    @staticmethod
    def _check_units(declarations, bindings, units):
        """Refuse an app input that reads streams in different units.

        A function sees bare values, so one input must have one unit. A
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
                found.setdefault((name, role), {}).setdefault(unit, []).append(row["stream"])
        for (name, role), by_unit in sorted(found.items()):
            if len(by_unit) > 1:
                listed = "; ".join(f"{unit}: {', '.join(sorted(set(streams)))}"
                                   for unit, streams in sorted(by_unit.items()))
                raise ValueError(
                    f"app {name!r} input {role!r} reads streams in different units ({listed}); "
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
            name, group = instance["template"], instance["key"]
            declaration = declarations[name]
            claimed = replacements.claimed_inputs(declaration)
            for port, spec in declaration["outputs"].items():
                if port not in claimed:
                    streams[instance["outputs"][port]] = spec
            roles = set(claimed.values())
            sources.update(row["stream"] for row in bindings[name, group] if row["role"] in roles)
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
        # The worker checks each port's results against its value kind.
        ports = {port: spec.get("value_kind", "numeric") for port, spec in sorted(declaration["outputs"].items())}
        sequential = function.get("sequential", False)
        replaced = sorted(replacements.claimed_inputs(declaration))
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

            if (identity(old["function"]) == identity(function)
                    and all(old[field] == declaration[field] for field in ("outputs", "window"))):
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
            f"{function['entrypoint']!r}, {window!r}, {ports!r}, {replaced!r}, "
            f"{sequential!r}, {runtime!r}, {helpers!r})\n"
        ).encode()
        digest = sha256(code).hexdigest()
        return {
            "module": f"aq_app_{digest}", "name": "__acquirium_calculate",
            "digest": digest, "mode": "per_window",
        }, [("", source), *(("", contents) for _, contents in helpers.values()),
            ("aq_app_", code)], runtime

    def _candidate(self, declarations, *, redeploy=()):
        """Build a candidate plan and the module artifacts needed to activate it."""
        if not declarations:
            return {"templates": [], "instances": [], "bindings": []}, [], self.graph.graph_status()["source_version"]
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
        return plan, modules, view.revision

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
        next change or snapshot read, which waits for them."""
        with self.lock:
            status = self.core.engine.status()
            snapshot = self.core.engine.snapshot()
            if self.catalog is not None:
                self._catalog_revision = snapshot.catalog_revision
            self._adopt(snapshot.plan())
            if status["pending"]:
                self._pending = Receipt(status["accepted"]), None
            else:
                self.reconcile()

    def _install(self, declarations, *, redeploy=()):
        """Activate a changed plan and adopt it after the engine publishes it."""
        plan, modules, revision = self._candidate(declarations, redeploy=redeploy)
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

    def deploy(self, apps):
        """Deploy declarations together, as one plan, and inspect them.

        Declarations that read each other must be deployed in the same call
        or after the apps they read. Deploying an unchanged declaration again
        rechecks its runtime, so a pinned distribution's upgrade takes effect.
        """
        with self.lock:
            self._settle()
            definitions = [_definition(app) for app in apps]
            names = [definition["name"] for definition in definitions]
            if len(set(names)) != len(names):
                raise ValueError("each app may be deployed once per call")
            declarations = dict(self.state["apps"])
            declarations.update(zip(names, definitions))
            self._install(declarations, redeploy=set(names))
            return [self.inspect(name) for name in names]

    def remove(self, names):
        """Remove apps together; apps that read a removed one must go with it."""
        with self.lock:
            self._settle()
            declarations = dict(self.state["apps"])
            for name in names:
                if name not in declarations:
                    raise KeyError(name)
                del declarations[name]
            self._install(declarations)
            return [{"name": name, "status": "removed", "active_plan": _plan_id(self.state["plan"])}
                    for name in names]

    def preview(self, apps):
        """Report what deploying ``apps`` together would do, without publishing it."""
        with self.lock:
            definitions = {definition["name"]: definition for definition in map(_definition, apps)}
            declarations = {**self.state["apps"], **definitions}
            plan, _, _ = self._candidate(declarations, redeploy=set(definitions))
            preview = self.core.engine.preview(plan)
            templates = {t["id"]: t for t in plan["templates"]}
            groups = {}
            for row in plan["bindings"]:
                groups.setdefault(row["template"], {}).setdefault(row["instance"], {}).setdefault(
                    row["role"], []).append(row["stream"])
            result = []
            for name in definitions:
                template = templates[name]
                report = template["annotations"]["report"]
                result.append({
                    "name": name, "dry_run": True, "plan": _plan_id(plan),
                    "active_plan": _plan_id(self.state["plan"]), "epoch": preview["base"],
                    "freshness": template["definition"]["freshness"],
                    "matches": report["matches"], "warnings": _warnings(report),
                    "within_limits": all(item["within_limits"] for (key, item) in preview["instances"].items()
                                         if key[0] == name),
                    "instances": [
                        {"template": template_id, "key": key, **counts}
                        for (template_id, key), counts in preview["instances"].items() if template_id == name
                    ],
                    "groups": groups.get(name, {}),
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
            name = row["template"]
            if name in selected:
                instances.setdefault(name, []).append(row)
                streams.extend(row["outputs"].values())
        inputs = {}
        for binding in plan["bindings"]:
            name = binding["template"]
            if name in selected:
                key = (name, binding["instance"])
                inputs.setdefault(key, []).append({
                    "stream": binding["stream"], "role": binding["role"],
                    "valid_from": binding["valid_from"], "valid_to": binding["valid_to"],
                    "context": json.loads(binding["context"]),
                })
        failures_by_app = {}
        failed_streams = self.core.failures(snapshot, streams) if streams else []
        for stream in failed_streams:
            name, group = stream["instance"]
            failures_by_app.setdefault(name, {})[_operator_id(name, group)] = stream["behind"]

        active_plan = _plan_id(plan)
        result = []
        for name in names:
            definition, spec = declarations[name], specs[name]
            failures = failures_by_app.get(name, {})
            operators = []
            for instance in instances.get(name, []):
                group = instance["key"]
                outputs = {key: value for key, value in instance["outputs"].items() if key in definition["outputs"]}
                operator = {
                    "id": _operator_id(name, group), "inputs": inputs.get((name, group), []),
                    "outputs": outputs, "parameters": instance["parameters"],
                    "function": definition["function"],
                    "window": definition["window"],
                }
                operator["version"] = _digest([spec, instance["parameters"], outputs, instance["annotations"]])
                operators.append(operator)
            errors = [item["message"] for item in failures.values() if "message" in item]
            if errors:
                status = "failed"
            elif pending:
                status = "pending"
            elif failures:
                status = (
                    "refreshing" if all(item["reason"] == "refreshing" for item in failures.values())
                    else "blocked"
                )
            else:
                status = "active"
            result.append({
                "name": name, "definition": definition, "operators": operators, "status": status,
                "active_plan": active_plan, "freshness": spec["freshness"],
                "error": error or "\n".join(dict.fromkeys(errors)) or None,
                "stale": bool(failures), "failures": failures,
                "matches": report[name]["matches"], "warnings": _warnings(report[name]),
            })
        return result

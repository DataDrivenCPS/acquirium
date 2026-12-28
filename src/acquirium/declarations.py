"""Transform declarations bind a calculation class to plant measurements.

A subclass of ``aq.Transform`` names the input labels it consumes, the outputs
it publishes, its window, and defines ``calculate``. An instance
binds each label to a query, a named stream, or another transform's output, and
optionally names a ``for_each`` scope query. ``aq.CanonicalTransform`` is the
same for a cleaned measurement that replaces the one it reads.

``to_dict`` compiles an instance to the server's
``acquirium.transforms.Declaration`` form: in the server, for the transforms
its configuration lists, or in a client, for ``client.preview``. Compilation
freezes each query as SPARQL and records which result columns hold the stream,
the scope, the measurement point, the units, and each query alias. The server
runs those queries again whenever the graph changes, so new equipment gains an
instance without a reload.

Only the configuration's ``[[transforms]]`` entries install instances.
``client.preview`` checks the impact of installing them. In a trial, only
the binding fields go to the server. The class runs on the client or,
with locally supplied frames, without a server at all.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, replace
from typing import Any, Mapping

from acquirium.transform_spec import FixedBucket, Pointwise, Rolling, is_simple_name
from acquirium.transforms import (
    CANONICAL_INPUT, CANONICAL_PORT, Declaration, Output, Replacement, Selection, output_query, stream_query,
)
from acquirium.capture import capture, positional_parameters
from acquirium.internals.timestamps import time_ns
from acquirium.internals.ranges import select_ranges

_WINDOWS = (Pointwise, FixedBucket, Rolling)


def _check_window(cls):
    """Require a declared window even when a notebook skips construction."""
    if not isinstance(cls.window, _WINDOWS):
        raise TypeError(f"{cls.__name__}.window is aq.Pointwise(), aq.FixedBucket(...) or aq.Rolling(...)")


def _check_batch(cls):
    """Require an explicit batch implementation on the concrete transform.

    A subclass can change calculate without updating its parent's batch
    method. Only the class that opts in asserts the two are equivalent.
    """
    if "calculate_batch" in vars(cls):
        method = f"{cls.__name__}.calculate_batch"
        if len(positional_parameters(cls.calculate_batch, method)) != 4:
            raise ValueError(f"{method} takes self, data, windows and parameters")


def _query_type():
    from acquirium.Client.explore.core import Query
    return Query


def _stream_type():
    from acquirium.Client.streams import Stream
    return Stream


def _dropped(graph):
    return {nid for nid, node in graph.nodes.items() if (node.constraints or {}).get("dropped")}


def _aliases(graph, dropped):
    return ", ".join(repr(alias) for nid, alias in sorted(graph.aliases_reverse.items())
                     if nid not in dropped) or "none"


def _measurement(query, what):
    """The query's one measurement node, or a ValueError naming the problem."""
    graph = query.query_graph
    dropped = _dropped(graph)
    # A measurement another one is chained from (a transform output scoped by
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


def _transforms_named(query):
    """The transforms a query's measurements name with ``transform=``; they install first."""
    names = set()
    for info in query.query_graph.data_nodes.values():
        value = info.filters.get("transform")
        if isinstance(value, str):
            names.add(value)
        elif isinstance(value, (list, tuple, set, frozenset)):
            names.update(item for item in value if isinstance(item, str))
    return names


def _resolved(query, what):
    """Refuse a query whose text was never resolved; see ``bind_queries``."""
    if query.unresolved:
        names = ", ".join(repr(text) for text in query.unresolved)
        raise ValueError(
            f"{what} names {names}, which only a client can resolve; the server resolves them "
            "when it installs the transform, and client.preview does with your client"
        )


class InputBindingError(ValueError):
    """A declaration input whose query text could not be resolved.

    ``input`` names it (``for_each`` or ``measurement`` for those
    selections) and ``expected`` says what resolution needs.
    """

    def __init__(self, message, *, input, expected=None):
        super().__init__(message)
        self.input, self.expected = input, expected


def bind_queries(declaration, client):
    """A copy of a transform whose queries resolve their text with ``client``.

    Queries declared with ``aq.Query()`` keep texts such as ``"pump"``
    unresolved (see ``Query.bind``). The server calls this with its
    in-process ``ManagerReads`` for each configured declaration before
    compiling it. Preview, scope discovery and stored trials use the
    caller's ``AcquiriumClient``. Queries that name everything by URI
    are kept as they are.
    """
    def bound(label, value):
        if not (isinstance(value, _query_type()) and value.unresolved):
            return value
        try:
            return value.bind(client)
        except Exception as error:
            # Name the input whose text failed, so a reload can say which.
            raise InputBindingError(
                f"input {label!r}: {error}", input=label,
                expected="each text names one class, quantity kind or unit in the server's graph",
            ) from error

    result = copy.copy(declaration)
    if hasattr(result, "bindings"):
        result.bindings = {label: bound(label, value) for label, value in result.bindings.items()}
    for attribute in ("for_each", "measurement"):
        if hasattr(result, attribute):
            setattr(result, attribute, bound(attribute, getattr(result, attribute)))
    return result


def _query_selection(query, what, *, scope_alias, exclude_transform, target_unit=None, scope_measurement=False):
    """Compile one input query.

    ``scope_alias`` names the alias whose match is the row's scope, or is
    None for an input that binds to every instance; ``scope_measurement``
    scopes by the measurement itself, as a canonical transform does.
    """
    _resolved(query, what)
    graph = query.query_graph
    node, dropped = _measurement(query, what)
    if scope_measurement:
        column = f"v{node}"
    elif scope_alias is not None:
        scope_node = graph.resolve_alias(scope_alias)
        if scope_node is None or scope_node in dropped:
            raise ValueError(
                f"{what} has no alias {scope_alias!r}, the for_each scope alias; "
                f"its aliases are {_aliases(graph, dropped)}"
            )
        column = f"v{scope_node}"
    else:
        column = None
    return Selection(
        query.to_sparql(),
        stream=f"ext{node}",
        scope=column,
        unit=f"extunit{node}",
        point_unit=f"unit{node}",
        point=f"v{node}",
        aliases=tuple((alias, f"v{nid}") for nid, alias in sorted(graph.aliases_reverse.items())
                      if nid not in dropped),
        target_unit=target_unit,
        exclude_transform=exclude_transform,
        # Every measurement follows canonical unless the query selects
        # "raw" or "exact"; see replacements.input_view.
        view=query.selected_view,
        depends_on=tuple(sorted(_transforms_named(query))),
    )


def _scope_selection(query, what):
    """Compile a ``for_each`` query: its focus node's matches are the scopes.

    Returns the selection, the scope alias, and whether outputs attach to
    the scope: they do to an entity, and not to a measurement point.
    """
    if not isinstance(query, _query_type()):
        raise TypeError(f"{what} must be a query such as aq.Query().entity(...)")
    _resolved(query, what)
    graph = query.query_graph
    focus = graph.current_pointer
    dropped = _dropped(graph)
    if focus is None or focus in dropped or focus not in graph.aliases_reverse:
        raise ValueError(f"{what} must end at the entity or measurement each instance is for")
    selection = Selection(
        query.to_sparql(), scope=f"v{focus}",
        depends_on=tuple(sorted(_transforms_named(query))),
    )
    return selection, graph.aliases_reverse[focus], focus not in graph.data_nodes


@dataclass(frozen=True)
class OutputRef:
    """One transform's output port, read exactly: ``upstream.output("port")``.

    Unlike a query naming ``transform=`` and ``port=``, a reference does not
    follow a canonical transform that later replaces the output.
    """

    transform: Any
    port: str

    def selection(self, reader, label):
        if self.transform.name == reader:
            raise ValueError(f"transform {reader!r} input {label!r} cannot read its own output")
        return Selection(
            output_query(self.transform.name, self.port), scope="scope",
            upstream=self.transform.name, upstream_port=self.port, depends_on=(self.transform.name,),
        )


def _check_parameters(name, parameters, scope_parameters):
    if not isinstance(parameters, Mapping):
        raise TypeError(f"{name}: parameters= maps names to values")
    if not isinstance(scope_parameters, Mapping) or any(
        not isinstance(values, Mapping) for values in scope_parameters.values()
    ):
        raise TypeError(f"{name}: scope_parameters= maps scope URIs to parameter mappings")


def _bound(name, what, value):
    """An activity bound in UTC nanoseconds, or None for an open end.

    Bounds are absolute: relative text such as "30 days ago" is refused
    rather than resolved against the time of the reload."""
    try:
        return time_ns(value)
    except ValueError as error:
        raise ValueError(
            f"{name}: {what}= is an absolute time (ISO 8601, a datetime or UTC nanoseconds), "
            f"not {value!r}") from error


def _check_name(cls, name):
    if not is_simple_name(name):
        raise ValueError(f"{cls.__name__}: name= uses only letters, digits, _, . and -")


def _labels(value, what):
    if not isinstance(value, tuple) or any(not isinstance(item, str) or not item for item in value):
        raise TypeError(f"{what} is a tuple of input labels, such as (\"flow\",)")
    if len(set(value)) != len(value):
        raise ValueError(f"{what} repeats a label")
    return value


class Transform:
    """A calculation class whose instances supply bindings and defaults.

    Use the class method ``simulate`` on local frames. Pass a bound
    instance to ``client.simulate`` for stored inputs or ``client.preview``
    for the impact of installing it.

    Subclasses set these class attributes and define ``calculate``:

    ``inputs``
        Labels of ordinary inputs, each bound to exactly one stream per
        instance.
    ``collection_inputs``
        Labels of inputs that accept one or more streams per instance.
    ``outputs``
        ``{port: aq.Output()}``.
    ``window``
        ``aq.Pointwise()``, ``aq.FixedBucket(...)`` or ``aq.Rolling(...)``.

    ``calculate(self, inputs, context)`` returns ``{port: value}``; adding a
    fourth parameter named ``previous`` makes the transform sequential (see
    ``acquirium.functions``). The worker builds the class without calling
    ``__init__``, so ``calculate`` can use class attributes and helper
    methods, and an instance's values reach it only through ``context``.
    Independent fixed buckets can also define
    ``calculate_batch(self, inputs, windows, parameters)``. Each input
    frame carries a ``window`` key. Return a frame per port keyed by
    ``window`` and ``time``, or NotImplemented to run ordinary calls.

    An instance takes ``name``, ``inputs`` (``{label: query, stream, or
    upstream.output(port)}``), and optionally ``for_each``, a query whose
    final node is the entity or measurement each instance is for, plus
    ``parameters`` and ``scope_parameters`` (``{scope URI: {...}}``).

    ``active_from`` and ``active_until`` limit every instance to the windows
    anchored in ``[active_from, active_until)``. Each is an absolute time: an
    ISO 8601 string (UTC unless it names an offset), a datetime, or UTC
    nanoseconds; leave one out for an open end. ``scope_active`` overrides
    either bound per scope URI, as in ``{scope: {"active_from": ...}}``. A
    window inside the bounds still reads its whole look-back and
    look-ahead; a sequential transform starts from no previous result at
    its first active window. Changing the bounds evaluates the windows that
    become active and retracts the results of those that no longer are.
    Outputs attach to the scope entity, so a query reaches them as
    ``.measurement(transform=name, port=port)``.
    """

    inputs: tuple[str, ...] = ()
    collection_inputs: tuple[str, ...] = ()
    outputs: Mapping[str, Output] = {}
    window = None

    @classmethod
    def _check_inputs(cls, name, inputs):
        """Check the class and input labels before binding queries or local frames."""
        labels = _labels(cls.inputs, f"{cls.__name__}.inputs")
        collections = _labels(cls.collection_inputs, f"{cls.__name__}.collection_inputs")
        if set(labels) & set(collections):
            raise ValueError(f"{cls.__name__}: a label is either an input or a collection input, not both")
        if not labels and not collections:
            raise ValueError(f"{cls.__name__} declares no inputs")
        if not isinstance(cls.outputs, Mapping) or not cls.outputs or any(
            not isinstance(port, str) or not port or not isinstance(spec, Output)
            for port, spec in cls.outputs.items()
        ):
            raise TypeError(f"{cls.__name__}.outputs maps port names to aq.Output()")
        _check_window(cls)
        if hasattr(cls, "freshness"):
            raise ValueError(f"Remove {cls.__name__}.freshness. All transforms follow input publication.")
        if not isinstance(inputs, Mapping):
            raise TypeError(f"{name}: inputs= requires a mapping keyed by the declared input labels")
        declared = set(labels) | set(collections)
        if set(inputs) != declared:
            missing, unknown = sorted(declared - set(inputs)), sorted(set(inputs) - declared)
            detail = "; ".join(part for part in (
                f"missing {missing}" if missing else "", f"unknown {unknown}" if unknown else "") if part)
            raise ValueError(f"{name}: inputs= binds exactly the declared labels ({detail})")

    @classmethod
    def _sequential(cls):
        """Validate the calculation signature without capturing source files."""
        _check_batch(cls)
        parameters = positional_parameters(getattr(cls, "calculate", None), f"{cls.__name__}.calculate")
        if len(parameters) not in (3, 4) or (len(parameters) == 4 and parameters[3] != "previous"):
            raise ValueError(
                f"{cls.__name__}.calculate must take (self, inputs, context), "
                "or (self, inputs, context, previous) to run sequentially"
            )
        return len(parameters) == 4

    @classmethod
    def simulate(cls, *, inputs, scope=None, parameters=None, start=None, end=None, ranges=None):
        """Run independent windows locally on pandas or Polars frames.

        Supply every label in calculation units, including any history or
        look-ahead. Half-open ranges select anchors. Returns a Polars frame
        per port. No client, graph or deployable source file is required.
        """
        from acquirium.simulation import offline
        return offline(cls, inputs, scope, parameters, select_ranges(ranges, start, end))

    def __init__(self, *, name, inputs, for_each=None, parameters=None, scope_parameters=None,
                 active_from=None, active_until=None, scope_active=None):
        cls = type(self)
        if cls is Transform:
            raise TypeError("subclass aq.Transform and define calculate()")
        _check_name(cls, name)
        cls._check_inputs(name, inputs)
        parameters = {} if parameters is None else parameters
        scope_parameters = {} if scope_parameters is None else scope_parameters
        _check_parameters(cls.__name__, parameters, scope_parameters)
        if for_each is not None and not isinstance(for_each, _query_type()):
            raise TypeError(f"{name}: for_each= is a query such as aq.Query().entity(...)")
        self.name = name
        self.for_each = for_each
        self.bindings = dict(inputs)
        self.parameters = dict(parameters)
        self.scope_parameters = {str(key): dict(value) for key, value in scope_parameters.items()}
        self.active_from = _bound(name, "active_from", active_from)
        self.active_until = _bound(name, "active_until", active_until)
        if scope_active is None:
            scope_active = {}
        if not isinstance(scope_active, Mapping) or any(
            not isinstance(bounds, Mapping) for bounds in scope_active.values()
        ):
            raise TypeError(f"{name}: scope_active= maps scope URIs to {{'active_from': ..., 'active_until': ...}}")
        self.scope_active = {
            str(scope): {key: _bound(name, f"scope_active[{str(scope)!r}][{key!r}]", value)
                         for key, value in bounds.items()}
            for scope, bounds in scope_active.items()
        }

    def __repr__(self):
        return f"{type(self).__name__}(name={self.name!r})"

    def _results(self, inputs, context, previous):
        """The worker's call: ``calculate``, with ``previous`` when sequential
        (see ``acquirium.functions``)."""
        if previous is None:
            return self.calculate(inputs, context)
        return self.calculate(inputs, context, previous)

    def _batch_results(self, inputs, windows, parameters):
        """Pass every labelled frame to the batch implementation together."""
        return self.calculate_batch(inputs, windows, parameters)

    def output(self, port: str) -> OutputRef:
        """This transform's ``port``, read exactly by another transform."""
        if port not in type(self).outputs:
            raise ValueError(f"{self.name} has no output {port!r}; its outputs are {sorted(type(self).outputs)}")
        return OutputRef(self, port)

    def to_dict(self) -> dict:
        """The declaration's JSON form, as a client sends it."""
        return self.declaration().to_dict()

    def declaration(self) -> Declaration:
        """Compile to the server's declaration form."""
        cls = type(self)
        sequential = cls._sequential()
        return Declaration(**self._binding_fields(), function=capture(cls, sequential=sequential))

    def _binding_fields(self):
        """Compile scope and role selections without inspecting source files."""
        cls = type(self)
        scope, scope_alias, attach = None, None, False
        if self.for_each is not None:
            scope, scope_alias, attach = _scope_selection(self.for_each, f"{self.name}: for_each")
        selections = {}
        for label, value in self.bindings.items():
            what = f"{self.name}: input {label!r}"
            if isinstance(value, OutputRef):
                # The server checks the pairing of scopes, since only it sees every transform.
                selections[label] = value.selection(self.name, label)
            elif isinstance(value, _stream_type()):
                selections[label] = Selection(stream_query(str(value)))
            elif isinstance(value, _query_type()):
                selections[label] = _query_selection(value, what, scope_alias=scope_alias, exclude_transform=self.name)
            else:
                raise TypeError(f"{what} must be a query, a stream, or a transform's output(port)")
        return dict(
            name=self.name, inputs=selections, outputs=dict(cls.outputs),
            window=cls.window,
            scope=scope, collections=tuple(cls.collection_inputs),
            parameters=self.parameters, scope_parameters=self.scope_parameters, attach=attach,
            active_from=self.active_from, active_until=self.active_until,
            scope_active=self.scope_active,
        )


class CanonicalTransform:
    """A calculation class that cleans a measurement into its authoritative version.

    Subclasses set ``window`` and define ``calculate(self, readings,
    context)``, which returns the cleaned series as a frame with ``time``
    and ``value`` (or ``text``). A fixed bucket keeps every returned row
    within its bounds. It also accepts a scalar or an untimestamped single
    row, which it stamps at the bucket start. Pointwise and rolling windows
    keep the frame's row at the output time.

    A fixed bucket can also define ``calculate_batch(self, readings,
    windows, parameters)``. Return one frame with ``window``, ``time`` and
    the cleaned values, or NotImplemented to run ordinary calls.

    An instance takes ``name`` and ``measurement``: a query with one
    measurement, each of whose matches gets its own instance, or an
    upstream's ``output(...)``, one instance per upstream instance. Every
    other reader of that measurement then reads the canonical values,
    including transforms whose queries match it. ``unit`` converts each
    stream to a compatible unit before ``calculate`` sees it. ``parameters``
    and ``scope_parameters`` (keyed by measurement point) reach it through
    ``context``. A later stage takes this one's ``output()`` as its ``measurement``.
    """

    window = None

    @classmethod
    def _check_calculation(cls):
        """Validate the canonical method without requiring a source file."""
        _check_window(cls)
        _check_batch(cls)
        parameters = positional_parameters(getattr(cls, "calculate", None), f"{cls.__name__}.calculate")
        if len(parameters) != 3:
            raise ValueError(f"{cls.__name__}.calculate must take (self, readings, context)")

    @classmethod
    def simulate(cls, *, inputs, scope=None, parameters=None, start=None, end=None, ranges=None):
        """Run on a local 'measurement' frame already in calculation units.

        The cleaned output frame is returned on the 'canonical' port.
        """
        from acquirium.simulation import offline
        return offline(cls, inputs, scope, parameters, select_ranges(ranges, start, end))

    def __init__(self, *, name, measurement, parameters=None, scope_parameters=None, unit=None):
        cls = type(self)
        if cls is CanonicalTransform:
            raise TypeError("subclass aq.CanonicalTransform and define calculate()")
        _check_name(cls, name)
        _check_window(cls)
        parameters = {} if parameters is None else parameters
        scope_parameters = {} if scope_parameters is None else scope_parameters
        _check_parameters(cls.__name__, parameters, scope_parameters)
        if unit is not None and not (isinstance(unit, str) and unit):
            raise TypeError(f"{name}: unit= names a unit")
        if not isinstance(measurement, (OutputRef, _query_type())):
            raise TypeError(f"{name}: measurement= is a query or an upstream's output()")
        self.name = name
        self.measurement = measurement
        self.parameters = dict(parameters)
        self.scope_parameters = {str(key): dict(value) for key, value in scope_parameters.items()}
        self.unit = unit

    def __repr__(self):
        return f"{type(self).__name__}(name={self.name!r})"

    def output(self) -> OutputRef:
        """This stage's cleaned series, for a later stage or a transform to read exactly."""
        return OutputRef(self, CANONICAL_PORT)

    def _results(self, inputs, context, previous):
        """Return the cleaned readings on the single replacement port."""
        (readings,) = inputs.values()
        return {CANONICAL_PORT: self.calculate(readings, context)}

    def _batch_results(self, inputs, windows, parameters):
        """Wrap the cleaned frame on the same replacement port as calculate."""
        (readings,) = inputs.values()
        result = self.calculate_batch(readings, windows, parameters)
        return NotImplemented if result is NotImplemented else {CANONICAL_PORT: result}

    def to_dict(self) -> dict:
        """The declaration's JSON form, as a client sends it."""
        return self.declaration().to_dict()

    def declaration(self) -> Declaration:
        """Compile to the server's declaration form: a transform whose one port
        replaces its one input, with one instance per measurement matched or
        per upstream instance."""
        cls = type(self)
        cls._check_calculation()
        return Declaration(**self._binding_fields(), function=capture(cls))

    def _binding_fields(self):
        """Compile the replacement selection, including its target unit."""
        if isinstance(self.measurement, OutputRef):
            selection = replace(self.measurement.selection(self.name, CANONICAL_INPUT), target_unit=self.unit)
        else:
            if self.measurement.selected_view:
                raise ValueError(
                    f"{self.name}: a canonical transform cleans the measurement its query selects and "
                    "takes no view; pass an earlier stage's output() as measurement= to chain"
                )
            selection = _query_selection(
                self.measurement, f"{self.name}: measurement", scope_alias=None,
                exclude_transform=self.name, target_unit=self.unit, scope_measurement=True,
            )
        return dict(
            name=self.name, inputs={CANONICAL_INPUT: selection},
            outputs={CANONICAL_PORT: Replacement(of=CANONICAL_INPUT, unit=self.unit)},
            window=type(self).window,
            parameters=self.parameters, scope_parameters=self.scope_parameters,
        )

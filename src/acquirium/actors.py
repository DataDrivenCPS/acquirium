"""Actor classes, their messages, and the input snapshots their callbacks read."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from functools import cached_property
from typing import Generic, TypeVar

from escapement import Snapshot
import polars as pl

from acquirium.Client.explore.core import Query
from acquirium.Client.streams import Stream
from acquirium.transform_spec import duration_ns, is_simple_name
from acquirium.internals.timestamps import time_ns

State = TypeVar("State")
Timestamp = datetime | int | str
Value = int | float | str

_READING_SCHEMA = {"time": pl.Datetime("ns", "UTC"), "value": pl.Float64, "text": pl.String}
_STREAM_SCHEMA = {"stream_uri": pl.String, **_READING_SCHEMA}
_QUERY_SCHEMA = {"input": pl.String, **_STREAM_SCHEMA}


@dataclass(frozen=True)
class _BoundInput:
    streams: tuple[str, ...]
    metadata: pl.DataFrame | None = None
    match_key: tuple | None = None
    # The storage view every stream reads: "canonical", "raw", or "stored"
    # for a query with .view("exact"); see replacements.input_view.
    view: str = "canonical"


@dataclass(frozen=True)
class InputSnapshot:
    """Read the actor's resolved inputs at one published epoch."""

    _snapshot: Snapshot
    _inputs: Mapping[str, _BoundInput]
    graph_revision: int | None = None

    @property
    def epoch(self) -> int:
        return self._snapshot.epoch

    def read(self, name: str, *, start: Timestamp | None = None,
             end: Timestamp | None = None) -> pl.DataFrame:
        """Read a named input over [start, end), with stream URIs for query inputs."""
        binding = self._inputs[name]
        frame = self._read_streams(binding, time_ns(start), time_ns(end))
        return frame.drop("stream_uri") if binding.metadata is None else frame

    def metadata(self, name: str) -> pl.DataFrame:
        """Return the captured query metadata or the URI of an explicit stream."""
        binding = self._inputs[name]
        if binding.metadata is None:
            return pl.DataFrame({"stream_uri": binding.streams})
        return binding.metadata.clone()

    def query(self, *names: str) -> SnapshotQuery:
        """Build a deferred read over the named inputs, or all inputs by default."""
        selected = tuple(dict.fromkeys(names)) if names else tuple(self._inputs)
        for name in selected:
            if name not in self._inputs:
                raise KeyError(name)
        return SnapshotQuery(self, selected)

    @cached_property
    def _plan(self):
        return self._snapshot.plan()

    def _read_streams(self, binding: _BoundInput, start: int | None,
                      end: int | None) -> pl.DataFrame:
        # Read all resolved stages in one storage call, then relabel each row
        # with the bound stream URI in binding order. Unwritten streams return
        # no rows.
        from acquirium.replacements import ready_canonical, resolve

        streams = binding.streams
        if not streams:
            return pl.DataFrame(schema=_STREAM_SCHEMA)
        stages = resolve(self._plan, streams, view=binding.view)
        if binding.view == "canonical":
            stages = ready_canonical(self._snapshot, stages, plan=self._plan)
        unique_stages = list(dict.fromkeys(stages.values()))
        raw = pl.DataFrame(self._snapshot.read(unique_stages, start=start, end=end))
        if raw.is_empty():
            return pl.DataFrame(schema=_STREAM_SCHEMA)
        mapping = pl.DataFrame({
            "stream_uri": list(streams),
            "stage": [stages[stream] for stream in streams],
            "_order": list(range(len(streams))),
        })
        return (
            mapping.join(
                raw.select(pl.col("stream").cast(pl.String).alias("stage"),
                           "time", pl.col("number").alias("value"), "text"),
                on="stage", how="inner",
            )
            .sort("_order", "time")
            .select("stream_uri", "time", "value", "text")
        )


@dataclass(frozen=True)
class SnapshotQuery:
    """A read-only dataframe query over inputs already bound for one tick."""

    _snapshot: InputSnapshot
    _names: tuple[str, ...]

    def dataframe(self, *, start: Timestamp | None = None,
                  end: Timestamp | None = None) -> pl.DataFrame:
        """Collect rows over [start, end), labeled by input name and stream URI."""
        start_ns, end_ns = time_ns(start), time_ns(end)
        frames = [
            self._snapshot._read_streams(self._snapshot._inputs[name], start_ns, end_ns)
            .select(pl.lit(name).alias("input"), *_STREAM_SCHEMA)
            for name in self._names
        ]
        return pl.concat(frames) if frames else pl.DataFrame(schema=_QUERY_SCHEMA)


@dataclass(frozen=True)
class TimerFired:
    """One scheduled check and the published inputs available to it."""

    name: str
    scheduled_at: datetime
    interval: timedelta
    snapshot: InputSnapshot


@dataclass(frozen=True)
class InputChange:
    """Changes to one declared input's streams and captured metadata."""

    added_streams: tuple[str, ...]
    removed_streams: tuple[str, ...]
    old_metadata: pl.DataFrame
    new_metadata: pl.DataFrame


@dataclass(frozen=True)
class GraphChange:
    """One actor's affected inputs and its snapshot at the new graph revision."""

    old_revision: int
    new_revision: int
    inputs: Mapping[str, InputChange]
    snapshot: InputSnapshot


@dataclass(frozen=True)
class Transition(Generic[State]):
    """State to save and time/value pairs to publish under named outputs."""

    state: State
    writes: Mapping[str, Sequence[tuple[Timestamp, Value]]] = field(default_factory=dict)


class Actor:
    """A stateful calculation run on timers; each instance runs once.

    Subclasses set these class attributes and define the callbacks:

    ``inputs``
        Labels of the streams or queries the actor reads from each snapshot.
    ``outputs``
        ``{port: aq.Output()}``; the actor publishes readings to these ports.
    ``timers``
        ``{name: interval}``, each a duration string such as ``"4s"`` or a
        timedelta, with at least one timer.
    ``state_codec``
        Optional: an object codec class, such as ``aq.PickleCodec``, that
        encodes the whole state; without one the state is JSON.

    ``initial_state()`` returns the first state and ``on_timer(tick)`` returns
    an ``aq.Transition``; ``on_graph_change(change)`` optionally handles
    changes to query inputs. The runtime sets ``self.state`` to the last
    committed state before each callback, so a failed callback never leaks
    its changes into the next one.

    An instance takes ``name`` and ``inputs``, ``{label: stream or query}``,
    and is installed by listing it in an ``[[actors]]`` configuration entry.
    Stream and query inputs read each measurement's canonical stage.
    """

    inputs: tuple[str, ...] = ()
    outputs: Mapping[str, object] = {}
    timers: Mapping[str, timedelta | str] = {}
    state_codec: type | None = None

    def __init__(self, *, name: str, inputs: Mapping[str, Stream | Query] | None = None) -> None:
        from acquirium.transforms import Output

        cls = type(self)
        if cls is Actor:
            raise TypeError("subclass aq.Actor and define initial_state() and on_timer()")
        if not is_simple_name(name):
            raise ValueError("actor name must contain only letters, digits, _, ., or -")
        for method in ("initial_state", "on_timer"):
            if not callable(getattr(cls, method, None)):
                raise ValueError(f"{cls.__name__} must define {method}()")
        on_graph_change = getattr(cls, "on_graph_change", None)
        if on_graph_change is not None and not callable(on_graph_change):
            raise ValueError("actor on_graph_change must be callable")
        labels = cls.inputs
        if not isinstance(labels, tuple) or any(not isinstance(label, str) or not label for label in labels):
            raise TypeError(f"{cls.__name__}.inputs is a tuple of input labels")
        bindings = dict(inputs or {})
        if set(bindings) != set(labels):
            raise ValueError(f"{name}: inputs= binds exactly the declared labels {sorted(labels)}")
        for label, declaration in bindings.items():
            if not isinstance(declaration, (Stream, Query)):
                raise ValueError(f"actor input {label!r} must be a Stream handle or a Query")
            if isinstance(declaration, Query):
                graph = declaration.query_graph
                if not any(not graph.nodes[node].constraints.get("dropped") for node in graph.data_nodes):
                    raise ValueError(f"actor input {label!r} must select a measurement")
        if not isinstance(cls.outputs, Mapping) or any(
            not isinstance(port, str) or not port or not isinstance(spec, Output)
            for port, spec in cls.outputs.items()
        ):
            raise TypeError(f"{cls.__name__}.outputs maps port names to aq.Output()")
        if not isinstance(cls.timers, Mapping) or not cls.timers:
            raise ValueError("an actor needs at least one positive timer interval")
        timer_ns = {}
        for timer, interval in cls.timers.items():
            if not isinstance(timer, str) or not timer:
                raise ValueError("actor timers must have nonempty names")
            ns = duration_ns(interval, "timer interval")
            if ns <= 0:
                raise ValueError("an actor needs at least one positive timer interval")
            if ns % 1000:
                raise ValueError("actor timer intervals must have microsecond precision")
            timer_ns[timer] = ns
        if cls.state_codec is not None:
            from acquirium.ObjectCodecs import codec_path
            codec_path(cls.state_codec)
        self.name = name
        self.bindings = bindings
        # Each timer's period in nanoseconds, the unit the scheduler counts in.
        self.timer_ns = timer_ns
        self.state = None

    def __repr__(self):
        return f"{type(self).__name__}(name={self.name!r})"

    @property
    def source_id(self) -> str:
        """Source under which Acquirium registers and publishes the outputs."""
        return f"actor:{self.name}"

    def value_kinds(self) -> dict[str, str]:
        """Each output port's value kind, ``"numeric"`` or ``"text"``."""
        return {port: spec.value_kind for port, spec in type(self).outputs.items()}

    def identity(self) -> dict:
        """What makes a reload restart this actor: its captured file, bindings,
        outputs, timers and codec.

        Requires the class to be defined at the top level of a ``.py`` file,
        as a configured actor is.
        """
        from acquirium.capture import capture
        from acquirium.ObjectCodecs import codec_path

        cls = type(self)
        return {
            "function": capture(cls).identity(),
            "inputs": {label: str(value) if isinstance(value, Stream) else value.to_sparql()
                       for label, value in sorted(self.bindings.items())},
            "outputs": {port: asdict(spec) for port, spec in sorted(cls.outputs.items())},
            "timers": dict(sorted(self.timer_ns.items())),
            "codec": None if cls.state_codec is None else codec_path(cls.state_codec),
        }

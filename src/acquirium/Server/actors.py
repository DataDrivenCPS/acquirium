"""Run configured actors alongside the Escapement epoch engine.

Each actor processes timer and graph messages against a pinned input snapshot.
The engine publishes an actor's readings and its state checkpoint together.
After a restart, the actor resumes from the published checkpoint.

A checkpoint is a text reading on the actor's state stream. Without a codec
it holds the JSON state. With ``state_codec``, the encoded bytes are first
written durably to the actor's directory under ``actor-state/<name>/``, and
the checkpoint holds their digest, size, codec, and the library versions
that wrote them; only the latest published checkpoint's bytes are kept.
``reconcile`` installs exactly the configured actors: an actor no longer
listed stops and its checkpoint is deleted, a changed one restarts from its
committed state.
"""

from collections import Counter, deque
from collections.abc import Mapping
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass
import shutil
from datetime import datetime, timedelta, timezone
import json
import logging
from math import isfinite
from pathlib import Path
from threading import Event, Lock, Thread
from time import monotonic, time_ns as clock_ns
from types import MappingProxyType
from uuid import uuid4

from escapement import Capacity, Closed, Refused, Timeout
import polars as pl
import pyarrow as pa

from acquirium.actors import Actor, GraphChange, InputChange, InputSnapshot, TimerFired, Transition, _BoundInput
from acquirium.internals.atomic_file import ContentStore
from acquirium.Client.data_object import _parse_sparql_bindings
from acquirium.Client.explore.attributes import Attr, Registry
from acquirium.Client.explore.core import Query
from acquirium.Client.explore.typed import result_datatypes
from acquirium.Client.streams import Stream
from acquirium.app_spec import duration_ns
from acquirium.core import Core, time_ns
from acquirium.internals.models import compute_stream_uri
from acquirium.Storage.graph_store import OxigraphGraphStore, sparql_results_to_rows
from acquirium.Storage.values import typed_value_series

log = logging.getLogger(__name__)
SECOND = 1_000_000_000
STATE_DIRECTORY = "actor-state"
DEFAULT_MAX_STATE_BYTES = 64 * 1024 * 1024
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class _ActorBindings:
    revision: int
    inputs: Mapping[str, _BoundInput]


class _ActorRegistry(Registry):
    def __init__(self, client, known: dict[str, Attr]):
        super().__init__(client)
        self._known = known

    def _discovered(self) -> dict[str, Attr]:
        # A declaration can still refer to a custom attribute after its
        # last value is removed. Keep its predicates available to compile.
        if self._found is None:
            self._known.update(super()._discovered())
        return self._known


class _ActorQueryClient:
    """The read methods the explore builder needs while binding actor inputs."""

    def __init__(self, graph: OxigraphGraphStore):
        self._graph = graph
        self.base_url = f"actor-graph:{uuid4()}"

    def sparql_query(self, query: str, include_dependencies: bool = True, *, wait_for_fresh: bool = False) -> dict:
        result = self._graph.sparql_query_json(
            query, include_dependencies=include_dependencies, wait_for_fresh=wait_for_fresh,
        )
        if result is None:
            raise ValueError("actor input queries must select metadata rows")
        return sparql_results_to_rows(result)

    def graph_version(self) -> int:
        return self._graph.graph_status()["published_version"]

    @staticmethod
    def compact_uri(uri: str) -> str:
        return uri


def checkpoint_stream(name: str) -> str:
    """The stream holding an actor's committed checkpoint."""
    return f"urn:acquirium:actor-state:{name}"


class _Checkpoints:
    """Encode, store and restore one actor's state.

    Without a codec the checkpoint text is ``{"state", "timers"}``. With a
    codec, ``encode`` stores the state's bytes durably before returning the
    checkpoint text that names them, so the bytes exist whenever a published
    checkpoint refers to them. ``restore`` refuses a checkpoint written by
    another codec or other library versions rather than guessing.
    """

    def __init__(self, actor: Actor, directory: Path | None, max_bytes: int):
        from acquirium.ObjectCodecs import codec_path

        codec = type(actor).state_codec
        self.actor, self.max_bytes = actor, max_bytes
        self.codec = None if codec is None else codec()
        self.codec_path = None if codec is None else codec_path(codec)
        self.store = None
        self.runtime = None
        if codec is not None:
            if directory is None:
                raise ValueError(f"actor {actor.name!r} encodes its state, which needs a data directory")
            self.store = ContentStore(directory, ".state")
            self.runtime = _state_runtime(actor)

    def encode(self, state, timers) -> str:
        if self.codec is None:
            return json.dumps({"state": state, "timers": timers}, allow_nan=False)
        from acquirium.ObjectCodecs import encode

        data = encode(self.codec, state, label=f"{self.actor.name} state")
        if len(data) > self.max_bytes:
            raise ValueError(
                f"actor {self.actor.name!r} state encodes to {len(data)} bytes, over the "
                f"{self.max_bytes}-byte actor_state_max_bytes limit"
            )
        digest = self.store.put(data)
        return json.dumps({"codec": self.codec_path, "sha256": digest, "size": len(data),
                           "runtime": self.runtime, "timers": timers}, allow_nan=False)

    def restore(self, text: str):
        """The state and timer progress a checkpoint records."""
        data = json.loads(text)
        encoded = "codec" in data
        if encoded != (self.codec is not None):
            raise ValueError(
                f"actor {self.actor.name!r} checkpoint was written "
                f"{'with codec ' + data['codec'] if encoded else 'as JSON'}, but the actor now uses "
                f"{self.codec_path or 'JSON'}; remove the actor from the configuration and reload "
                "to start from its initial state"
            )
        if not encoded:
            return data["state"], data["timers"]
        if (data["codec"], data["runtime"]) != (self.codec_path, self.runtime):
            changed = [key for key, old, new in (("codec", data["codec"], self.codec_path),
                                                 ("runtime", data["runtime"], self.runtime)) if old != new]
            raise ValueError(
                f"actor {self.actor.name!r} checkpoint {data['sha256']} was written with another "
                f"{' and '.join(changed)} ({data['codec']}, {data['runtime']}; now {self.codec_path}, "
                f"{self.runtime}); restore those versions, or remove the actor and reload to start over"
            )
        stored = self.store.get(data["sha256"])
        if stored is None:
            raise ValueError(f"actor {self.actor.name!r} checkpoint {data['sha256']} is missing its state bytes")
        return self.codec.loads(stored), data["timers"]

    def retain(self, text: str | None) -> None:
        """Delete every stored state but the one ``text`` refers to."""
        if self.store is None or not self.store.directory.is_dir():
            return
        keep = json.loads(text).get("sha256") if text is not None else None
        for path in self.store.directory.glob(f"*{self.store.suffix}"):
            if path.name != f"{keep}{self.store.suffix}":
                path.unlink(missing_ok=True)


def _state_runtime(actor: Actor) -> dict:
    """The interpreter and the libraries the actor's file imports, which decoding may need."""
    import sys
    from importlib import metadata

    from acquirium.capture import capture

    dependencies = capture(type(actor)).dependencies
    return {
        "interpreter": [sys.implementation.name, *sys.version_info[:2]],
        "distributions": {name: metadata.version(name) for name in dependencies},
    }


@dataclass
class _Worker:
    actor: Actor
    identity: dict | None
    thread: Thread
    wake: Event
    halt: Event


class ActorSupervisor:
    """The running actors, each on its own thread.

    ``reconcile`` installs exactly the configured actors; ``start`` runs one
    directly. ``directory`` holds the encoded states under
    ``actor-state/<name>/`` and records which actors have ever run, so an
    actor removed from the configuration while the server was down still
    has its checkpoint deleted.
    """

    def __init__(self, core: Core, graph: OxigraphGraphStore | None = None, *,
                 directory: Path | None = None, max_state_bytes: int = DEFAULT_MAX_STATE_BYTES):
        self.core = core
        self.graph = graph
        self.directory = None if directory is None else Path(directory) / STATE_DIRECTORY
        self.max_state_bytes = int(max_state_bytes)
        self._query_client = _ActorQueryClient(graph) if graph is not None else None
        self.stop = Event()
        self.lock = Lock()
        self.workers: dict[str, _Worker] = {}

    def _known(self) -> set[str]:
        """Actors with a state directory: those that have run on this server."""
        if self.directory is None or not self.directory.is_dir():
            return set()
        return {path.name for path in self.directory.iterdir() if path.is_dir()}

    def reconcile(self, actors, *, dry_run: bool = False) -> dict:
        """Run exactly ``actors``: start new ones, restart changed ones, stop the rest.

        A stopped actor's checkpoint and stored state are deleted, so adding
        it again starts from its initial state. An actor whose declaration
        is unchanged keeps running.
        """
        desired = {}
        for actor in actors:
            if not isinstance(actor, Actor):
                raise ValueError(f"[[actors]] entries name aq.Actor instances, not {type(actor).__name__}")
            if desired.setdefault(actor.name, actor) is not actor:
                raise ValueError(f"two actors are named {actor.name!r}")
        identities = {name: actor.identity() for name, actor in desired.items()}
        with self.lock:
            running = {name: worker.identity for name, worker in self.workers.items()}
        known = set(running) | self._known()
        added = sorted(desired.keys() - known)
        removed = sorted(known - desired.keys())
        changed = sorted(name for name in desired.keys() & known
                         if name not in running or running[name] != identities[name])
        kept = sorted(desired.keys() - set(added) - set(changed))
        if not dry_run:
            for name in removed:
                self._halt(name)
                self.delete_state(name)
            for name in changed:
                self._halt(name)
            for name in [*changed, *added]:
                self.start(desired[name], identity=identities[name])
        # An actor known only from its state directory restarts as "changed".
        return {"dry_run": dry_run, "added": added, "removed": removed,
                "changed": [name for name in changed if name in running],
                "kept": kept + [name for name in changed if name not in running]}

    def delete_state(self, name: str) -> None:
        """Delete an actor's checkpoint and its stored state bytes."""
        receipt = self.core.clear(f"actor:{name}", f"remove-actor:{uuid4().hex}", [checkpoint_stream(name)])
        self.core.wait(receipt)
        if self.directory is not None:
            shutil.rmtree(self.directory / name, ignore_errors=True)

    def _halt(self, name: str, timeout: float = 30) -> None:
        with self.lock:
            worker = self.workers.pop(name, None)
        if worker is None:
            return
        worker.halt.set()
        worker.wake.set()
        worker.thread.join(timeout)
        if worker.thread.is_alive():
            # Put it back, so a later reload waits for it again.
            with self.lock:
                self.workers.setdefault(name, worker)
            raise RuntimeError(f"actor {name!r} is still running a callback; reload again once it returns")

    def start(self, actor: Actor, *, identity: dict | None = None):
        if self.graph is None and any(isinstance(value, Query) for value in actor.bindings.values()):
            raise ValueError("query inputs require an actor supervisor with a graph store")
        with self.lock:
            if self.stop.is_set():
                return
            if actor.name in self.workers:
                raise ValueError(f"duplicate actor name {actor.name!r}")
            if self.directory is not None:
                (self.directory / actor.name).mkdir(parents=True, exist_ok=True)
            wake, halt = Event(), Event()
            thread = Thread(target=self._run, args=(actor, wake, halt), name=actor.source_id, daemon=True)
            self.workers[actor.name] = _Worker(actor, identity, thread, wake, halt)
            thread.start()

    def close(self, timeout):
        with self.lock:
            self.stop.set()
            workers = list(self.workers.values())
            for worker in workers:
                worker.halt.set()
                worker.wake.set()
        deadline = None if timeout is None else monotonic() + timeout
        for worker in workers:
            worker.thread.join(None if deadline is None else max(0, deadline - monotonic()))
            if worker.thread.is_alive():
                log.warning("%s is still finishing its handler", worker.thread.name)

    def _run(self, actor: Actor, wake: Event, halt: Event):
        try:
            graph_handler = getattr(actor, "on_graph_change", None)
            if all(isinstance(value, Stream) for value in actor.bindings.values()):
                graph_handler = None
            watch = self.graph.watch_query_revisions(wake) if graph_handler is not None else nullcontext()
            with watch:
                self._run_messages(actor, graph_handler, wake, halt)
        except Closed:
            if not halt.is_set():
                log.exception("Engine closed while %s was running", actor.source_id)
        except Exception:
            log.exception("%s stopped", actor.source_id)

    def _input_snapshot(self, actor: Actor, pins: ExitStack, previous: _ActorBindings | None,
                        known_attributes: dict[str, Attr], *, track_changes: bool) -> InputSnapshot:
        """Pin a data epoch and reuse semantic bindings while the graph revision holds."""
        if all(isinstance(value, Stream) for value in actor.bindings.values()):
            snapshot = pins.enter_context(self.core.pinned_snapshot())
            return InputSnapshot(snapshot, {
                name: _BoundInput((str(stream),)) for name, stream in actor.bindings.items()
            })

        # Pin data once the inferred graph is fresh. Release the graph lock
        # before calling user code, while keeping the data epoch pinned.
        with self.graph.current_query_view() as revision:
            snapshot = pins.enter_context(self.core.pinned_snapshot())
            if previous is not None and previous.revision == revision:
                return InputSnapshot(snapshot, previous.inputs, revision)
            registry = _ActorRegistry(self._query_client, known_attributes)
            inputs = {}
            for name, declaration in actor.bindings.items():
                if isinstance(declaration, Stream):
                    inputs[name] = _BoundInput((str(declaration),))
                    continue
                # A declaration may already have a client-side result cached.
                query = Query(client=self._query_client, query_graph=declaration.query_graph,
                              cache={"_registry": registry})
                matches, *_ = _parse_sparql_bindings(query, include_dependencies=True)
                streams = tuple(sorted({stream for _, _, stream in matches}))
                key = _match_key(query.execute()) if track_changes else None
                inputs[name] = _BoundInput(streams, query.metadata(include_internals=True), key)
        return InputSnapshot(snapshot, inputs, revision)

    def _run_messages(self, actor: Actor, graph_handler, wake: Event, halt: Event):
        """Restore the committed state and dispatch graph changes and timer ticks serially.

        ``saved`` is always the checkpoint text of the last published
        transition, or of the initial state before the first one. Every
        callback starts from it: a callback that fails, or whose transition
        is rejected, leaves no trace in the next one's ``self.state``.
        """
        checkpoint = checkpoint_stream(actor.name)
        checkpoints = _Checkpoints(
            actor, None if self.directory is None else self.directory / actor.name, self.max_state_bytes,
        )
        # Pending requests from the previous server can contain the last checkpoint.
        if not self._wait_for_publication(self.core.engine.status()["accepted"], halt):
            return
        with self.core.pinned_snapshot() as snapshot:
            saved = _load_checkpoint(snapshot, checkpoint)
        del snapshot
        if saved is None:
            # Encoding up front stores a codec's bytes, so the first callback
            # decodes them like any later one, and initial_state runs once.
            saved = checkpoints.encode(actor.initial_state(), {})
        # A checkpoint from another codec or runtime raises here and stops
        # the actor; its committed state is left untouched.
        reuse = checkpoints.restore(saved)
        committed_timers = dict(reuse[1])
        # Every earlier request has published, so no other stored state can
        # still become the checkpoint; the bytes of a tick interrupted by the
        # last shutdown are deleted here.
        checkpoints.retain(saved)

        periods = {name: duration_ns(interval, "timer interval")
                   for name, interval in actor.intervals.items()}
        now = clock_ns()
        deadlines = {name: (now // period + 1) * period for name, period in periods.items()}
        due = deque()
        previous = None
        timer_turn = False
        known_attributes: dict[str, Attr] = {}
        if graph_handler is not None:
            wake.set()  # Establish the initial set of bindings before waiting for changes.
        while not halt.is_set():
            if not due:
                wake.wait(max(0, (min(deadlines.values()) - clock_ns()) / SECOND))
                if halt.is_set():
                    return
                now = clock_ns()
                # When an actor falls behind, run the newest due tick for each timer.
                due.extend(sorted((now // periods[name] * periods[name], name)
                                  for name, deadline in deadlines.items() if deadline <= now))
                for scheduled, name in due:
                    deadlines[name] = scheduled + periods[name]

            with ExitStack() as pins:
                try:
                    if timer_turn:
                        # Give a due timer a turn with the bindings just delivered.
                        # Keep any wakeup for a newer graph revision pending.
                        timer_turn = False
                        snapshot = InputSnapshot(
                            pins.enter_context(self.core.pinned_snapshot()), previous.inputs, previous.revision,
                        )
                    else:
                        wake.clear()
                        snapshot = self._input_snapshot(
                            actor, pins, previous, known_attributes, track_changes=graph_handler is not None,
                        )
                except Closed:
                    raise
                except Exception:
                    log.exception("%s failed to resolve its input snapshot", actor.source_id)
                    if due:
                        due.popleft()
                    continue

                change = message = None
                description = "message dispatch"
                try:
                    if snapshot.graph_revision is not None:
                        if graph_handler is not None:
                            change = _graph_change(previous, snapshot)
                        previous = _ActorBindings(snapshot.graph_revision, snapshot._inputs)
                    timers = dict(committed_timers)
                    if change is not None:
                        timer_turn = bool(due)
                        callback, message = graph_handler, change
                        # Timer request IDs end in a numeric scheduled time.
                        request_id = f"graph-change:{change.new_revision}:transition"
                        description = f"graph change {change.old_revision} to {change.new_revision}"
                    elif due:
                        scheduled, name = due.popleft()
                        if scheduled <= timers.get(name, -1):
                            continue
                        scheduled_at = EPOCH + timedelta(microseconds=scheduled // 1000)
                        callback = actor.on_timer
                        message = TimerFired(name, scheduled_at, actor.intervals[name], snapshot)
                        timers[name] = scheduled
                        request_id = f"{name}:{scheduled}"
                        description = f"timer {name} at {scheduled_at}"
                    else:
                        continue

                    # A codec's state is decoded once and reused while
                    # callbacks succeed; JSON state is decoded every time,
                    # so the callback always gets its own copy.
                    state = reuse[0] if reuse is not None else checkpoints.restore(saved)[0]
                    reuse = None
                    actor.state = state
                    transition = callback(message)
                    if not isinstance(transition, Transition):
                        raise TypeError("actor callbacks must return a Transition")
                    next_saved = checkpoints.encode(transition.state, timers)
                    frame = _prepare(actor, transition, checkpoint, next_saved)
                except Closed:
                    raise
                except Exception:
                    log.exception("%s failed on %s", actor.source_id, description)
                    continue
                finally:
                    del snapshot, change, message

            if self._commit(actor, request_id, frame, halt):
                # The next callback starts from the last published checkpoint.
                saved, committed_timers = next_saved, timers
                checkpoints.retain(saved)
                if checkpoints.codec is not None:
                    reuse = (transition.state, timers)

    def _commit(self, actor, request_id, frame, halt):
        """Admit the output rows and checkpoint together and wait for publication."""
        while not halt.is_set():
            try:
                receipt = self.core.ingest(actor.source_id, request_id, frame).receipt
            except Capacity:
                halt.wait(0.2)
            except (ValueError, Refused):
                log.exception("%s could not submit transition %s", actor.source_id, request_id)
                return False
            else:
                return self._wait_for_publication(receipt.sequence, halt)
        return False

    def _wait_for_publication(self, sequence: int, halt: Event) -> bool:
        while not halt.is_set():
            try:
                self.core.wait_for(sequence, timeout=1)
                return True
            except Timeout:
                continue
        return False


def _match_key(result):
    # SPARQL may return rows in a different order for the same matches.
    # Include RDF datatypes so changes hidden by lexical equality still count.
    rows = Counter(tuple(zip(row, types)) for row, types in zip(result["rows"], result_datatypes(result)))
    return tuple(result["columns"]), rows


def _graph_change(previous: _ActorBindings | None, snapshot: InputSnapshot) -> GraphChange | None:
    revision = snapshot.graph_revision
    if previous is None or revision is None or previous.revision == revision:
        return None
    affected = {}
    for name, current in snapshot._inputs.items():
        old = previous.inputs[name]
        if current.metadata is None or (old.streams == current.streams and old.match_key == current.match_key):
            continue
        affected[name] = InputChange(
            added_streams=tuple(sorted(set(current.streams) - set(old.streams))),
            removed_streams=tuple(sorted(set(old.streams) - set(current.streams))),
            old_metadata=old.metadata.clone(),
            new_metadata=current.metadata.clone(),
        )
    if not affected:
        return None
    return GraphChange(previous.revision, revision, MappingProxyType(affected), snapshot)


def _load_checkpoint(snapshot, stream):
    """The actor's saved checkpoint text, or None before its first save."""
    checkpoint = pa.RecordBatchReader.from_stream(snapshot.read([stream], limit=1, values="text")).read_all()
    return checkpoint["text"][0].as_py() if checkpoint.num_rows else None


def _prepare(actor, transition, checkpoint, saved):
    """Validate an actor's output rows and include its checkpoint as a text reading."""
    kinds_by_port = actor.value_kinds()
    streams, times, values, kinds = [checkpoint], [0], [saved], ["text"]
    for port, readings in transition.writes.items():
        if port not in kinds_by_port:
            raise ValueError(f"actor {actor.name!r} has no output {port!r}")
        kind = kinds_by_port[port]
        stream = str(compute_stream_uri(actor.source_id, port))
        for timestamp, value in readings:
            ts = time_ns(timestamp)
            if ts is None:
                raise ValueError("actor outputs require a timestamp")
            if kind == "numeric" and (type(value) not in (int, float) or not isfinite(value)):
                raise ValueError(f"actor output {port!r} requires a finite number")
            if kind == "text" and not isinstance(value, str):
                raise ValueError(f"actor output {port!r} requires text")
            streams.append(stream)
            times.append(ts)
            values.append(value)
            kinds.append(kind)
    return pl.DataFrame({
        "stream_uri": streams, "ts": pl.Series(times, dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
        "value": typed_value_series(values), "value_kind": kinds,
    })

"""Run one configured actor, in its own process.

``ActorSupervisor`` starts each actor as ``python -m acquirium.actor_runner``;
``acquirium.internals.child_process`` describes how the two talk. The child
reaches the server only over HTTP:

1. **Setup.** Import the actor's class from its file, refuse it if the file
   changed since the server installed it, and rebuild the instance from the
   bound inputs the server sent. Restore the last published checkpoint
   (``GET /actors/<name>/checkpoint``), or encode ``initial_state()`` the
   first time. Setup reports success only after the state decodes, so a
   checkpoint from another codec or library version fails the start.
2. **Loop.** Timer ticks and graph changes run one at a time. Each callback
   gets an ``InputSnapshot`` pinned to one epoch and starts from the last
   committed state. Its transition's outputs and the new checkpoint go to
   the server as one request (``POST /actors/<name>/transition``) and the
   loop waits for it to publish before the next callback.

Query inputs are bound to streams once per graph revision. The runner polls
``/graph_version`` before each tick and, when the actor defines
``on_graph_change``, every ``graph_poll_interval`` seconds as well; a change
to an input's streams or metadata calls it before the next tick reads the
new bindings.

With ``state_codec``, a checkpoint holds the digest, size, codec and library
versions of encoded bytes stored under the actor's state directory. Bytes are
written durably before the checkpoint that names them is submitted, and only
the latest published checkpoint's bytes are kept.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
import json
import logging
from math import isfinite
from pathlib import Path
import sys
from threading import Event
from time import monotonic, time_ns as clock_ns
from types import MappingProxyType

from requests import HTTPError, RequestException

from acquirium.actors import Actor, GraphChange, InputChange, InputSnapshot, TimerFired, Transition, _BoundInput, state_directory
from acquirium.Client.data_object import _parse_sparql_bindings
from acquirium.Client.explore.attributes import Attr, Registry
from acquirium.Client.explore.core import Query
from acquirium.Client.explore.typed import result_datatypes
from acquirium.Client.streams import Stream
from acquirium.internals.atomic_file import is_sha256, sync_directory, write_atomic
from acquirium.internals.child_process import serve
from acquirium.internals.timestamps import datetime_from_ns, time_ns
from acquirium.replacements import input_view
from acquirium.transform_spec import duration

log = logging.getLogger(__name__)
SECOND = 1_000_000_000
GRAPH_POLL_INTERVAL = 5.0
# The largest encoded state an actor may commit. A bigger one fails its
# callback, so a runaway state never reaches the disk or the checkpoint.
MAX_STATE_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True)
class _ActorBindings:
    # The published graph revision the query inputs were bound at, or None
    # for an actor whose inputs are all explicit streams.
    revision: int | None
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


class _Checkpoints:
    """Encode, store and restore one actor's state.

    Without a codec the checkpoint text is ``{"state", "timers"}``. With a
    codec, ``encode`` stores the state's bytes durably before returning the
    checkpoint text that names them, so the bytes exist whenever a published
    checkpoint refers to them. Each state is ``<sha256>.state`` in the
    actor's directory. ``restore`` refuses a checkpoint written by another
    codec or other library versions rather than guessing.
    """

    def __init__(self, actor: Actor, directory: Path, max_state_bytes=None):
        from acquirium.ObjectCodecs import codec_path

        codec = type(actor).state_codec
        self.actor, self.root = actor, directory.parent
        if state_directory(self.root, actor.name) != directory:
            raise ValueError("Actor state directory must match the actor name")
        self.max_bytes = MAX_STATE_BYTES if max_state_bytes is None else max_state_bytes
        self.codec = None if codec is None else codec()
        self.codec_path = None if codec is None else codec_path(codec)
        self.runtime = None if codec is None else _state_runtime(actor)
        if codec is not None:
            # A state file is durable only once the directory entry naming
            # its directory is durable too.
            directory.mkdir(parents=True, exist_ok=True)
            sync_directory(directory.parent)

    def _path(self, digest: str) -> Path:
        path = state_directory(self.root, self.actor.name) / f"{digest}.state"
        if path.is_symlink():
            raise ValueError(f"Unsafe actor state file {path}")
        return path

    def encode(self, state, timers) -> str:
        if self.codec is None:
            return json.dumps({"state": state, "timers": timers}, allow_nan=False)
        from acquirium.ObjectCodecs import encode

        data = encode(self.codec, state, label=f"{self.actor.name} state")
        if len(data) > self.max_bytes:
            raise ValueError(
                f"actor {self.actor.name!r} state encodes to {len(data)} bytes, over the "
                f"{self.max_bytes}-byte limit for actor state"
            )
        digest = sha256(data).hexdigest()
        path = self._path(digest)
        # An existing file with other bytes, from an interrupted write, is replaced.
        if not path.exists() or path.read_bytes() != data:
            write_atomic(path, data)
        return json.dumps({"codec": self.codec_path, "sha256": digest, "size": len(data),
                           "runtime": self.runtime, "timers": timers}, allow_nan=False)

    def restore(self, text: str):
        """The state and timer progress a checkpoint records, decoded afresh."""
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
        digest = data["sha256"]
        if not is_sha256(digest):
            raise ValueError(f"actor {self.actor.name!r} checkpoint names an invalid digest {digest!r}")
        try:
            stored = self._path(digest).read_bytes()
        except FileNotFoundError:
            raise ValueError(f"actor {self.actor.name!r} checkpoint {digest} is missing its state bytes") from None
        if len(stored) != data["size"] or sha256(stored).hexdigest() != digest:
            raise ValueError(f"actor {self.actor.name!r} state bytes no longer match checkpoint {digest}")
        return self.codec.loads(stored), data["timers"]

    def retain(self, text: str) -> None:
        """Delete every stored state but the one ``text`` refers to."""
        if self.codec is None:
            return
        keep = json.loads(text)["sha256"]
        for path in state_directory(self.root, self.actor.name).glob("*.state"):
            if path != self._path(keep):
                path.unlink(missing_ok=True)


def _state_runtime(actor: Actor) -> dict:
    """The interpreter and the libraries the actor's file imports, which decoding may need."""
    from importlib import metadata

    from acquirium.capture import capture

    dependencies = capture(type(actor)).dependencies
    return {
        "interpreter": [sys.implementation.name, *sys.version_info[:2]],
        "distributions": {name: metadata.version(name) for name in dependencies},
    }


class ActorRunner:
    """Own one actor instance and run its callbacks until stopped.

    Lifecycle::

        runner = ActorRunner(actor, client, directory)
        runner.setup()    # restore the committed state
        runner.run()      # blocks until stop() is called from another thread

    ``client`` is an ``AcquiriumClient``. ``saved`` is always the checkpoint
    text of the last published transition, or of the initial state before
    the first one. Every callback starts from it: a callback that fails, or
    whose transition is rejected, leaves no trace in the next one's
    ``self.state``.
    """

    graph_poll_interval = GRAPH_POLL_INTERVAL

    def __init__(self, actor: Actor, client, directory: Path, *, max_state_bytes=None):
        self.actor, self.client = actor, client
        self.checkpoints = _Checkpoints(actor, directory, max_state_bytes)
        self.queries = any(isinstance(value, Query) for value in actor.bindings.values())
        self.graph_handler = getattr(actor, "on_graph_change", None) if self.queries else None
        self.halt = Event()
        # Set by stop(), and by tests that move the clock.
        self.wake = Event()
        self.saved: str | None = None
        self.committed_timers: dict[str, int] = {}
        # Custom attributes the input queries have named; see _ActorRegistry.
        self.known_attributes: dict[str, Attr] = {}

    def stop(self) -> None:
        """Ask run() to return after the current callback."""
        self.halt.set()
        self.wake.set()

    def setup(self) -> None:
        """Restore the committed state, encoding ``initial_state()`` before the first commit.

        Raises when the checkpoint cannot be decoded; the committed state is
        left untouched.
        """
        saved = self.client.actor_checkpoint(self.actor.name)
        if saved is None:
            # Encoding up front stores a codec's bytes, so the first callback
            # decodes them like any later one, and initial_state runs once.
            saved = self.checkpoints.encode(self.actor.initial_state(), {})
        _, timers = self.checkpoints.restore(saved)
        self.saved, self.committed_timers = saved, dict(timers)
        # Every earlier request has published, so no other stored state can
        # still become the checkpoint; the bytes of a tick interrupted by the
        # last shutdown are deleted here.
        self.checkpoints.retain(saved)

    def run(self) -> None:
        """Dispatch graph changes and timer ticks serially until stopped."""
        log.info("Running %s from its committed state", self.actor.source_id)
        periods = self.actor.timer_ns
        now = clock_ns()
        deadlines = {name: (now // period + 1) * period for name, period in periods.items()}
        bindings = None if self.queries else _ActorBindings(None, {
            name: _BoundInput((str(stream),)) for name, stream in self.actor.bindings.items()
        })
        # Query inputs bind at the first wake: at once for an actor that
        # handles graph changes, so the first change it sees is measured
        # from its start, and at the first tick otherwise.
        next_poll = monotonic()
        while not self.halt.is_set():
            timeout = (min(deadlines.values()) - clock_ns()) / SECOND
            if self.graph_handler is not None:
                timeout = min(timeout, next_poll - monotonic())
            self.wake.wait(max(0, timeout))
            self.wake.clear()
            if self.halt.is_set():
                return
            now = clock_ns()
            # When an actor falls behind, run the newest due tick for each timer.
            due = sorted((now // periods[name] * periods[name], name)
                         for name, deadline in deadlines.items() if deadline <= now)
            for scheduled, name in due:
                deadlines[name] = scheduled + periods[name]

            if self.queries and (due or monotonic() >= next_poll):
                next_poll = monotonic() + self.graph_poll_interval
                try:
                    bindings = self._rebind(bindings)
                except Exception:
                    log.exception("%s failed to resolve its inputs", self.actor.source_id)
                    continue
            for scheduled, name in due:
                if self.halt.is_set():
                    return
                if scheduled <= self.committed_timers.get(name, -1):
                    continue  # Committed before a restart.
                scheduled_at = datetime_from_ns(scheduled)
                self._dispatch(
                    self.actor.on_timer,
                    lambda snapshot: TimerFired(name, scheduled_at, duration(periods[name]), snapshot),
                    bindings, request_id=f"{name}:{scheduled}", description=f"timer {name} at {scheduled_at}",
                    timers={**self.committed_timers, name: scheduled},
                )

    def _rebind(self, previous: _ActorBindings | None) -> _ActorBindings:
        """Bind the query inputs at the current graph revision and deliver any change.

        The server publishes a query view with every earlier graph write
        before reporting the revision, so the queries see at least that
        revision; a later one is picked up again at the next poll.
        """
        revision = int(self.client.graph_status(fresh=True)["published_version"])
        if previous is not None and previous.revision == revision:
            return previous
        registry = _ActorRegistry(self.client, self.known_attributes)
        inputs = {}
        for name, declaration in self.actor.bindings.items():
            if isinstance(declaration, Stream):
                inputs[name] = _BoundInput((str(declaration),))
                continue
            query = Query(client=self.client, query_graph=declaration.query_graph,
                          cache={"_registry": registry})
            matches, *_ = _parse_sparql_bindings(query, include_dependencies=True)
            streams = tuple(sorted({stream for _, _, stream in matches}))
            key = _match_key(query.execute()) if self.graph_handler is not None else None
            inputs[name] = _BoundInput(streams, query.metadata(include_internals=True), key,
                                       view=input_view(declaration.selected_view))
        current = _ActorBindings(revision, inputs)
        affected = _affected_inputs(previous, current) if self.graph_handler is not None else None
        if affected:
            self._dispatch(
                self.graph_handler,
                lambda snapshot: GraphChange(previous.revision, revision, MappingProxyType(affected), snapshot),
                current, request_id=f"graph-change:{revision}:transition",
                description=f"graph change {previous.revision} to {revision}",
                timers=dict(self.committed_timers),
            )
        return current

    def _dispatch(self, callback, message, bindings, *, request_id, description, timers) -> None:
        """Run one callback from the committed state and commit its transition.

        ``message`` builds the callback's argument from an ``InputSnapshot``
        pinned to the current epoch. Timer request IDs end in a numeric
        scheduled time, graph changes in ``:transition``, so they never collide.
        """
        try:
            snapshot = InputSnapshot(self.client, self.client.engine_snapshot()["epoch"],
                                     bindings.inputs, bindings.revision)
            self.actor.state = self.checkpoints.restore(self.saved)[0]
            transition = callback(message(snapshot))
            if not isinstance(transition, Transition):
                raise TypeError("actor callbacks must return a Transition")
            saved = self.checkpoints.encode(transition.state, timers)
            rows = _prepare(transition)
        except Exception:
            log.exception("%s failed on %s", self.actor.source_id, description)
            return
        if self._commit(request_id, saved, rows):
            # The next callback starts from the last published checkpoint.
            self.saved, self.committed_timers = saved, timers
            self.checkpoints.retain(saved)

    def _commit(self, request_id: str, saved: str, rows: dict) -> bool:
        """Submit the output rows and checkpoint together and wait for publication.

        Retry transport failures with the same ID. If a later refusal
        leaves an earlier attempt uncertain, restore the published
        checkpoint before the next callback or any side-file cleanup.
        """
        receipt = None
        uncertain = False
        while receipt is None and not self.halt.is_set():
            try:
                receipt = self.client.actor_commit(self.actor.name, request_id, saved, rows)
            except HTTPError as error:
                if error.response is not None and 400 <= error.response.status_code < 500:
                    log.error("%s could not submit transition %s: %s",
                              self.actor.source_id, request_id, getattr(error, "detail", error))
                    if uncertain:
                        # A lost reply may precede a lifecycle refusal on retry.
                        # Setup waits for admitted work before restoring timers
                        # and pruning side files. A failed restore stops dispatch.
                        self.setup()
                    return False
                uncertain = True
                self.halt.wait(1)
            except RequestException:
                uncertain = True
                self.halt.wait(1)
        while receipt is not None and not self.halt.is_set():
            if receipt["published"]:
                return True
            try:
                # Only publication makes the new checkpoint authoritative.
                # A stalled evaluator must not stall independent timers.
                status = self.client.engine_status()
                if status["applied"] >= receipt["sequence"]:
                    return True
                if status["fault"]:
                    raise RuntimeError(f"Actor publication failed: {status['fault']}")
            except RequestException:
                pass
            self.halt.wait(0.1)
        return False


def _match_key(result):
    # SPARQL may return rows in a different order for the same matches.
    # Include RDF datatypes so changes hidden by lexical equality still count.
    rows = Counter(tuple(zip(row, types)) for row, types in zip(result["rows"], result_datatypes(result)))
    return tuple(result["columns"]), rows


def _affected_inputs(previous: _ActorBindings | None, current: _ActorBindings) -> dict[str, InputChange]:
    """The query inputs whose streams or matched rows changed between two bindings."""
    if previous is None:
        return {}
    affected = {}
    for name, new in current.inputs.items():
        old = previous.inputs[name]
        if new.metadata is None or (old.streams == new.streams and old.match_key == new.match_key):
            continue
        affected[name] = InputChange(
            added_streams=tuple(sorted(set(new.streams) - set(old.streams))),
            removed_streams=tuple(sorted(set(old.streams) - set(new.streams))),
            old_metadata=old.metadata.clone(),
            new_metadata=new.metadata.clone(),
        )
    return affected


def _prepare(transition: Transition) -> dict:
    """Lay out a transition's readings as ``stream_name``/``ts``/``number``/``text`` columns.

    Numbers go in ``number`` and strings in ``text``. The server checks each
    port and value against the output's registered kind when it commits.
    """
    rows = {"stream_name": [], "ts": [], "number": [], "text": []}
    for port, readings in transition.writes.items():
        for timestamp, value in readings:
            ts = time_ns(timestamp)
            if ts is None:
                raise ValueError("actor outputs require a timestamp")
            if isinstance(value, str):
                number, text = None, value
            elif type(value) in (int, float):
                number, text = float(value), None
                # A non-finite value cannot be sent as JSON. Treat it as
                # a rejected callback before the transport retry loop.
                if not isfinite(number):
                    raise ValueError(f"actor output {port!r} requires a finite number")
                if type(value) is int and number != value:
                    raise ValueError("integer reading cannot be represented exactly as Float64")
            else:
                raise ValueError(f"actor output {port!r} takes numbers or text, not {type(value).__name__}")
            rows["stream_name"].append(port)
            rows["ts"].append(ts)
            rows["number"].append(number)
            rows["text"].append(text)
    return rows


def _start(payload: dict) -> ActorRunner:
    """Rebuild the payload's actor, check its file, and restore its state.

    The payload holds the class's ``file`` and ``class`` name, the actor's
    ``name``, its bound ``inputs`` (a stream URI, or a query graph and view,
    per label), the ``function`` identity the server installed, its state
    ``directory``, and the server address.
    """
    from acquirium.capture import capture
    from acquirium.Client.client import AcquiriumClient
    from acquirium.Server.config import load_target

    client = AcquiriumClient(payload["server_url"], payload["server_port"], payload["use_ssl"])
    cls = load_target(f"{payload['file']}:{payload['class']}")
    if capture(cls).identity() != payload["function"]:
        raise ValueError(f"{payload['file']} changed since the actor was installed; run acquirium reload")
    inputs = {
        label: Stream(value) if isinstance(value, str)
        else Query(client=client, query_graph=value[0], selected_view=value[1])
        for label, value in payload["inputs"].items()
    }
    runner = ActorRunner(cls(name=payload["name"], inputs=inputs), client,
                         Path(payload["directory"]), max_state_bytes=payload["max_state_bytes"])
    runner.setup()
    return runner


if __name__ == "__main__":
    sys.exit(serve(_start))

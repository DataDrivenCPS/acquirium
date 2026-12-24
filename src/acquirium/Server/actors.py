"""Install configured actors and serve the requests their processes make.

Each configured actor runs in its own child process (``acquirium.actor_runner``),
started through the server's ``ChildSupervisor`` like a driver. This module
holds the server's half:

- ``ActorSupervisor.reconcile`` installs exactly the configured actors: an
  actor no longer listed stops and its checkpoint is deleted, a changed one
  restarts from its committed state, an unchanged one keeps running.
- ``load_checkpoint`` and ``commit_transition`` back the ``/actors`` routes.
  A transition's output readings and the actor's checkpoint are one engine
  request, so they publish together; after a restart the actor resumes from
  the last published checkpoint.

A checkpoint is a text reading on the actor's state stream, outside the
graph. Without a codec it holds the JSON state. With ``state_codec``, the
child first writes the encoded bytes durably under
``actor-state/<name>/``, and the checkpoint names them (see
``acquirium.actor_runner``).
"""

from __future__ import annotations

from collections.abc import Sequence
import json
import logging
from pathlib import Path
import shutil
from uuid import uuid4

import polars as pl

from acquirium.actors import Actor, state_directory, validate_actor_name, validate_directory
from acquirium.Client.streams import Stream
from acquirium.core import arrow_readings
from acquirium.internals.atomic_file import sync_directory, write_atomic
from acquirium.internals.models import compute_stream_uri

log = logging.getLogger(__name__)
STATE_DIRECTORY = "actor-state"
# Setup waits for every accepted request to publish before restoring the
# checkpoint, so it can take longer than a driver's.
SETUP_TIMEOUT = 120.0


def checkpoint_stream(name: str) -> str:
    """The stream holding an actor's committed checkpoint."""
    return f"urn:acquirium:actor-state:{name}"


class ActorSupervisor:
    """The configured actors, each running in a child process of ``children``.

    ``directory`` holds the encoded states under ``actor-state/<name>/`` and
    records which actors have ever run, so an actor removed from the
    configuration while the server was down still has its checkpoint deleted.
    """

    def __init__(self, core, children, *, directory: Path, max_state_bytes: int | None = None):
        if max_state_bytes is not None and (type(max_state_bytes) is not int or max_state_bytes < 1):
            raise ValueError("actor_state_max_bytes must be a positive integer")
        self.max_state_bytes = max_state_bytes
        self.core = core
        self.children = children
        self.directory = Path(directory) / STATE_DIRECTORY
        # The identity each started actor was installed with, and the error
        # of each configured actor whose last start failed, by name.
        # Deployment's reload lock keeps two reconciles from interleaving.
        self.identities: dict[str, dict] = {}
        self.failures: dict[str, str] = {}

    def _known(self) -> set[str]:
        """Actors with a state directory: those that have run on this server."""
        validate_directory(self.directory)
        if not self.directory.is_dir():
            return set()
        return {path.name for path in self.directory.iterdir() if path.is_dir() or path.is_symlink()}

    def _running(self) -> dict[str, dict]:
        """The identity of each started actor whose process is still running."""
        alive = {info["name"] for info in self.children.children("actor") if info["status"] == "running"}
        return {name: identity for name, identity in self.identities.items()
                if f"actor:{name}" in alive}

    def known(self):
        """Include durable checkpoints even if no child is currently running."""
        return self._known() | self.identities.keys()

    def running(self):
        """Only children still alive at the time of this report."""
        return sorted(self._running())

    def locations(self):
        """An unreadable record needs the same approval as an unknown owner."""
        locations = {}
        for name in self.known():
            path = state_directory(self.directory, name) / "declaration.json"
            try:
                value = json.loads(path.read_text()).get("location")
            except (OSError, ValueError, AttributeError):
                value = None
            locations[name] = value if isinstance(value, str) else None
        return locations

    def reconcile(self, actors: Sequence[Actor], *, dry_run: bool = False, identities=None, locations=None) -> dict:
        """Run exactly ``actors``: start new ones, restart changed ones, stop the rest.

        A stopped actor's checkpoint and stored state are deleted, so adding
        it again starts from its initial state. An actor whose declaration
        is unchanged keeps running. One that is not running, because its
        process exited, its last start failed or the server restarted, is
        started again and reported as ``restarted``. An actor that fails to
        start is reported under ``failed`` with its error, and the others
        still start.
        """
        desired = {}
        for actor in actors:
            if not isinstance(actor, Actor):
                raise ValueError(f"[[actors]] entries name aq.Actor instances, not {type(actor).__name__}")
            if desired.setdefault(actor.name, actor) is not actor:
                raise ValueError(f"two actors are named {actor.name!r}")
        if identities is None:
            identities = {name: actor.identity() for name, actor in desired.items()}
        running = self._running()
        known = set(self.identities) | set(self.failures) | self._known()
        # Validate every target before stopping any child or clearing a
        # checkpoint. A recovered name can predate today's validation.
        names = known | desired.keys()
        if len({name.casefold() for name in names}) != len(names):
            raise ValueError("actor names must identify distinct directories ignoring case")
        for name in names:
            state_directory(self.directory, name)
        changed = sorted(name for name in desired.keys() & running.keys() if running[name] != identities[name])
        report = {"dry_run": dry_run, "added": sorted(desired.keys() - known),
                  "removed": sorted(known - desired.keys()), "changed": changed,
                  "restarted": sorted(desired.keys() & known - running.keys()),
                  "kept": sorted(desired.keys() & running.keys() - set(changed)), "failed": {}}
        if not dry_run:
            for name in report["removed"]:
                self._halt(name)
                self.delete_state(name)
                self.failures.pop(name, None)
            for name in sorted(desired.keys() - set(report["kept"])):
                self._halt(name)
                folder = state_directory(self.directory, name)
                new = not folder.exists()
                try:
                    self._start(desired[name], identities[name])
                except Exception as error:
                    # A first setup can fail before writing any checkpoint.
                    # Its empty directory is not evidence of prior ownership.
                    if new and folder.exists() and not any(folder.iterdir()):
                        folder.rmdir()
                        sync_directory(self.directory)
                    log.error("actor %r failed to start: %s", name, error)
                    self.failures[name] = report["failed"][name] = str(error)
                else:
                    self.failures.pop(name, None)
            # Failed replacements keep their last successful owner. A kept
            # child can move without restarting when explicitly acknowledged.
            if locations:
                recorded = self.locations()
                for name in desired.keys() - report["failed"].keys():
                    if recorded.get(name) != locations[name]:
                        folder = state_directory(self.directory, name)
                        write_atomic(folder / "declaration.json", json.dumps({"location": locations[name]}).encode())
        return report

    def status(self) -> list[dict]:
        """Each configured actor's process status, by actor name.

        A running or exited process reports its ``pid``, ``started_at`` and
        ``status`` (``running``, or ``failed: exit code N``). An actor whose
        last start failed has no process and reports that error.
        """
        processes = [{**info, "name": info["name"].removeprefix("actor:")}
                     for info in self.children.children("actor")]
        started = {info["name"] for info in processes}
        processes += [{"name": name, "status": f"failed to start: {error}"}
                      for name, error in self.failures.copy().items() if name not in started]
        listed = {info["name"] for info in processes}
        processes.extend({"name": name, "status": "stopped"} for name in self._known() - listed)
        return sorted(processes, key=lambda info: info["name"])

    def delete_state(self, name: str) -> None:
        """Delete an actor's checkpoint and its stored state bytes."""
        path = state_directory(self.directory, name)
        receipt = self.core.clear(f"actor:{name}", f"remove-actor:{uuid4().hex}", [checkpoint_stream(name)])
        self.core.wait(receipt, derived=False)
        if path.exists():
            shutil.rmtree(state_directory(self.directory, name))
            sync_directory(self.directory)

    def _halt(self, name: str) -> None:
        """Stop an actor's process. One still in a callback after the timeout is killed."""
        self.identities.pop(name, None)
        try:
            self.children.stop_child(f"actor:{name}", kind="actor", timeout=30)
        except KeyError:
            pass  # Not running, or its process already exited.
        except RuntimeError as error:
            log.error("%s", error)  # It exited with an error while stopping.

    def _start(self, actor: Actor, identity: dict) -> None:
        """Start ``actor``'s process; returns once it has restored its state."""
        from acquirium.capture import class_file

        folder = state_directory(self.directory, actor.name)
        folder.mkdir(parents=True, exist_ok=True)
        # The folder is the recovery record even for JSON checkpoints.
        # Make both new directory entries durable before a child can write.
        sync_directory(self.directory.parent)
        sync_directory(self.directory)
        path, _, _ = class_file(type(actor))
        inputs = {
            label: str(value) if isinstance(value, Stream) else (value.query_graph, value.selected_view)
            for label, value in actor.bindings.items()
        }
        self.children.start_child(
            actor.source_id, "acquirium.actor_runner",
            {"file": str(path), "class": type(actor).__name__, "name": actor.name, "inputs": inputs,
             "function": identity["function"], "directory": str(folder),
             "max_state_bytes": self.max_state_bytes},
            setup_timeout=SETUP_TIMEOUT,
            details={"kind": "actor", "spec": f"{path}:{type(actor).__name__}"},
        )
        self.identities[actor.name] = identity


def load_checkpoint(core, name: str, *, timeout: float) -> str | None:
    """The actor's last published checkpoint text, or None before its first.

    Waits first for every request accepted so far, since one still pending
    from before a restart may hold the newest checkpoint. Raises
    ``escapement.Timeout`` if they do not publish within ``timeout``.
    """
    validate_actor_name(name)
    snapshot = core.wait_for(core.engine.status()["accepted"], timeout=timeout, derived=False)
    frame = pl.DataFrame(snapshot.read([checkpoint_stream(name)], limit=1, values="text"))
    return frame["text"][0] if frame.height else None


def commit_transition(manager, name: str, request_id: str, checkpoint: str, rows: dict):
    """Submit an actor's output rows and its checkpoint as one engine request.

    ``rows`` holds ``stream_name`` (an output port), ``ts`` (UTC
    nanoseconds), ``number`` and ``text`` columns. Each port must be a
    registered output of ``actor:<name>``, and each row must fill exactly the
    column of that output's value kind, with a finite number for a numeric
    one. Raises ``ValueError`` otherwise, which the route reports as 400.
    Returns the engine receipt; the same ``request_id`` resubmitted after a
    restart is accepted once.
    """
    validate_actor_name(name)
    source = f"actor:{name}"
    outputs = pl.DataFrame(rows, schema={"stream_name": pl.String, "ts": pl.Int64,
                                         "number": pl.Float64, "text": pl.String})
    refs = {port: str(compute_stream_uri(source, port)) for port in outputs["stream_name"].unique()}
    # Admission spans validation and acceptance. A deletion or relabel must
    # see every output and its checkpoint together, even on a late callback.
    with manager.lifecycle.admitting(set(refs.values())):
        # Only the actor's own registered outputs; the checkpoint is not a graph stream.
        kinds = manager._validate_refs(source, set(refs.values()))
        # The actor's process is user code, so the server checks each value
        # against its output's registered kind rather than trusting the child.
        numeric = pl.col("stream_name").is_in([port for port, ref in refs.items() if kinds[ref] == "numeric"])
        invalid = outputs.filter(
            pl.when(numeric)
            .then(pl.col("number").is_null() | ~pl.col("number").is_finite() | pl.col("text").is_not_null())
            .otherwise(pl.col("text").is_null() | pl.col("number").is_not_null())
        )
        if invalid.height:
            port = invalid["stream_name"][0]
            raise ValueError(f"actor output {port!r} requires "
                             f"{'a finite number' if kinds[refs[port]] == 'numeric' else 'text'}")
        frame = pl.concat([
            pl.DataFrame({"stream_uri": [checkpoint_stream(name)], "ts": [0], "number": [None], "text": [checkpoint]},
                         schema={"stream_uri": pl.String, "ts": pl.Int64, "number": pl.Float64, "text": pl.String}),
            outputs.select(pl.col("stream_name").replace_strict(refs, return_dtype=pl.String).alias("stream_uri"),
                           "ts", "number", "text"),
        ]).with_columns(pl.col("ts").cast(pl.Datetime("ns", "UTC")))
        return manager.core.engine.write(source, request_id, arrow_readings(frame))

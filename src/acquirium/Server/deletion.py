"""Deleting a source stream: preview, execution, recovery and undelete.

A stream lives in three places: its registration in the knowledge graph,
the transform plan that may bind it, and its Escapement stream. Deleting it
changes each in order, under the semantic lock (``Transforms.lock``) that
graph edits and transform installs already share:

1. **Block.** Record the deletion as ``deleting`` in the ledger with the
   Escapement stream ID it retires (``StreamLifecycle.begin``). From here
   writes and registrations of the stream are refused. Wait for writes
   admitted just before the block to reach the engine, and for the engine
   to apply them, so the ID is the one those writes went to.
2. **Graph.** Remove the stream's registration: its reference node, the
   links to it and its generated point when nothing else uses that point
   (``OxigraphGraphStore.stream_registration``). Plant properties and
   other streams stay.
3. **Plan.** Recompile the installed transforms against the graph and
   submit the plan without waiting for builds (``Transforms.submit``).
   Bindings to the stream go; instances that still match recalculate, ones
   left without a required input wait, and scopes that disappear lose
   their outputs, all through ordinary reconciliation.
4. **Retire.** Ask Escapement to retire the stream by its recorded ID.
   Escapement admits this against the plan just submitted and orders it
   after every write admitted before it.
5. **Done.** Mark the record ``deleted``. It stays as the stream's
   suspension until undelete.

Each step is idempotent and the record names the last one finished, so
recovery, and a repeated ``delete`` of a failed deletion, resume from there
with the original identity. The retirement's Escapement request ID derives
from the deletion's, so a lost acknowledgment returns the same receipt; once
Escapement has forgotten it, the stream no longer having the recorded ID
shows the retirement happened. No step ever looks the stream up by name to
choose what to retire, so an old deletion can never reach a new owner.

Preview runs the same graph lookup and compiles the plan against the graph
without the stream, then asks Escapement what activating it would do
(Section B's ``_previews``). It changes nothing and holds no lock while a
user reads it. It records what a confirmation must still find: the
stream's identity, the graph revision and the plan digest. ``delete``
rechecks them under the semantic lock and refuses a stale confirmation.
"""
from __future__ import annotations

import json
import logging
from pathlib import Path
import threading
import uuid
from datetime import datetime, timezone
from typing import Any, Callable

from escapement import NotFound, Receipt, Refused
from rdflib import Graph, URIRef

from acquirium.internals.atomic_file import write_atomic
from acquirium.internals.models import compute_stream_uri, looks_like_uri
from acquirium.replacements import annotation
from acquirium.Storage.graph_registry import (
    DERIVED_SOURCE_PREFIX, EXPERIMENT_SOURCE_PREFIX, METADATA_SOURCE_ID, PLANT_SOURCE_ID,
    SOURCE_GRAPH_PREFIX,
)
from acquirium.Storage.stream_lifecycle import (
    DELETED, DELETING, FAILED, STEPS, UNDELETED, WITHDRAWN, Deletion,
)
from acquirium.transforms import RevisionConflict

logger = logging.getLogger("acquirium.deletion")

#: How long each wait inside a deletion may take before it fails and can
#: be retried: the drain of in-flight writes and each engine wait.
STEP_TIMEOUT = 60.0
#: What a deletion preview tells the user about gaps.
GAP_NOTICE = (
    "Observations a driver skips while the stream is deleted leave a permanent gap: "
    "undelete starts an empty stream and replays nothing."
)


class PreviewStale(Exception):
    """The graph or the plan changed since the preview a confirmation was
    made from. ``preview`` is a fresh one to confirm instead."""

    code = "deletion_preview_stale"

    def __init__(self, preview: dict):
        super().__init__("the graph or the transform plan changed since the preview; review it again")
        self.preview = preview


class StreamIdentityChanged(Exception):
    """The stream a request named is no longer the one it saw: it was
    deleted, or the name now belongs to a later stream."""

    code = "stream_identity_changed"


class StaleLifecycleRequest(Exception):
    """An undelete named a deletion that is not the stream's current one."""

    code = "stale_lifecycle_request"


class OwnedStream(ValueError):
    """An installed declaration or experiment controls this stream."""


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _source_of(graph: URIRef, plant: URIRef) -> str | None:
    """The source ID owning a data graph, or ``None`` for Acquirium's own."""
    text = str(graph)
    if text == str(plant):
        return PLANT_SOURCE_ID
    if text.startswith(SOURCE_GRAPH_PREFIX):
        from urllib.parse import unquote
        return unquote(text.removeprefix(SOURCE_GRAPH_PREFIX))
    return None


class Deletions:
    """Stream deletion for one ``Manager``; see the module overview."""

    def __init__(self, manager, *, ownership: Path, drivers: Callable[[str], list[dict]] | None = None):
        self.ownership = ownership
        self.actor_outputs = json.loads(ownership.read_text()) if ownership.exists() else {}
        self.m = manager
        self.lifecycle = manager.lifecycle
        # The running drivers that report a source, set by the server once
        # its driver supervisor exists; used only to describe impact.
        self.drivers = drivers or (lambda source_id: [])

    # ----- naming -----

    def resolve(self, *, source_id: str | None = None, stream_name: str | None = None,
                stream: str | None = None) -> tuple[str, str, str]:
        """``(source_id, stream_name, stream_uri)`` of the stream a request names.

        Give ``source_id`` and ``stream_name``, or ``stream``: a stream
        reference URI, a point URI linked to exactly one stream, or a bare
        stream name that exactly one registered or deleted stream has. An
        ambiguous name is refused with its candidates, never guessed.
        """
        if source_id is not None and stream_name is not None:
            return source_id, stream_name, str(compute_stream_uri(source_id, stream_name))
        if stream is None:
            raise ValueError("name the stream with source_id and stream_name, or with stream")
        self.m._current_refs()
        refs = self.m._stream_refs
        known = {ref: (attrs["source_id"], attrs["stream_name"]) for ref, attrs in refs.items()}
        for record in self.lifecycle.listing():
            known.setdefault(record.stream_uri, (record.source_id, record.stream_name))
        if looks_like_uri(stream):
            if stream in known:
                return (*known[stream], stream)
            linked = sorted(self.m._point_refs.get(stream, ()))
            if len(linked) == 1:
                return (*known[linked[0]], linked[0])
            if linked:
                raise ValueError(f"point {stream} has several streams; name one: "
                                 + ", ".join(f"{known[r][0]}/{known[r][1]}" for r in linked))
            raise LookupError(f"no registered or deleted stream {stream}")
        matches = sorted({(source, name, ref) for ref, (source, name) in known.items()
                          if name == stream and source_id in (None, source)})
        if len(matches) == 1:
            return matches[0]
        if matches:
            raise ValueError(
                f"stream name {stream!r} is ambiguous; pass a source: "
                + ", ".join(f"--source {source!r}" for source, _, _ in matches))
        raise LookupError(f"no registered or deleted stream named {stream!r}")

    def install_actor_outputs(self, outputs, failed):
        """Keep installed ports across child failure, stopped actors and restart.

        The graph keeps registrations after declaration removal. Only an
        installed configuration can release a port for explicit deletion.
        """
        installed = {}
        for row in outputs:
            installed.setdefault(row["source_id"], []).append(row["stream_name"])
        # A failed replacement has not released the previous declaration.
        # Protect newly configured ports too, even when setup failed.
        for name in failed:
            source = f"actor:{name}"
            installed[source] = sorted(set(installed.get(source, ())) | set(self.actor_outputs.get(source, ())))
        if installed != self.actor_outputs:
            write_atomic(self.ownership, json.dumps(installed, sort_keys=True).encode())
            self.actor_outputs = installed

    def _refuse_owned(self, source_id: str, stream_name: str, ref: str) -> None:
        """Refuse owned streams and name the declaration or experiment."""
        if stream_name in self.actor_outputs.get(source_id, ()):
            raise OwnedStream(
                f"{stream_name!r} is an output of actor {source_id.removeprefix('actor:')!r}. "
                "Remove the output from its declaration and successfully reload before deleting the stream."
            )
        owner = None
        for instance in (self.m.transforms.state["plan"] or {}).get("instances", ()):
            if ref in instance["outputs"].values():
                owner = instance["template"]
        if owner is None and source_id.startswith(DERIVED_SOURCE_PREFIX):
            owner = source_id.removeprefix(DERIVED_SOURCE_PREFIX)
        if owner is not None:
            raise OwnedStream(
                f"{source_id}/{stream_name} is an output of transform {owner!r}: change or remove "
                "that transform to retire its outputs; nothing was changed")
        if source_id.startswith(EXPERIMENT_SOURCE_PREFIX):
            raise OwnedStream(
                f"{source_id}/{stream_name} belongs to an experiment run: delete the run instead; "
                "nothing was changed")

    # ----- identity -----

    def _engine_id(self, ref: str, snapshot=None) -> int | None:
        snapshot = self.m.core.engine.snapshot() if snapshot is None else snapshot
        try:
            row = snapshot.describe([ref])[0]
        except NotFound:
            return None
        return row["id"]

    def _identity(self, ref: str) -> dict[str, Any]:
        """What a confirmation must still find: the Escapement ID (``None``
        while never written), how many earlier deletions of the reference
        completed, the graph revision and the plan digest."""
        return {
            "stream_uri": ref,
            "engine_id": self._engine_id(ref),
            "deletions": self.lifecycle.completed(ref),
            "graph_revision": self.m.graph_store.graph_status()["source_version"],
            "plan": self.m.transforms.state.get("digest"),
        }

    # ----- preview -----

    def preview(self, *, source_id: str, stream_name: str) -> dict[str, Any]:
        """What deleting the stream would do, changing nothing. See the
        module overview; the CLI renders it with ``views.deletion_preview``."""
        ref = str(compute_stream_uri(source_id, stream_name))
        self._refuse_owned(source_id, stream_name, ref)
        for _ in range(3):
            try:
                return self._preview(source_id, stream_name, ref)
            except RevisionConflict:
                # The graph or plan moved while compiling: compile again.
                continue
        return self._preview(source_id, stream_name, ref)

    def _preview(self, source_id: str, stream_name: str, ref: str) -> dict[str, Any]:
        with self.m.transforms.lock:
            self.m.transforms._settle()
            state = self.m.transforms.state
            expect = self._identity(ref)
            found = self.m.graph_store.stream_registration(ref)
        self.m._current_refs()
        registered = ref in self.m._stream_refs
        active = self.lifecycle.active(ref)
        if not registered and expect["engine_id"] is None and active is None:
            raise LookupError(f"no registered stream {source_id}/{stream_name}")
        snapshot = self.m.core.engine.snapshot()
        info = self.m.core.info([ref], snapshot=snapshot)[ref] if expect["engine_id"] is not None else {
            "row_count": 0, "earliest": None, "latest": None}
        # Compile against each touched source graph without the removed triples.
        staged: dict[str, Graph] = {}
        for graph, s, p, o in found["remove"]:
            source = _source_of(graph, self.m.graph_store.main_graph_uri)
            if source is None or source == METADATA_SOURCE_ID:
                continue
            if source not in staged:
                staged[source] = self.m.graph_store.data_graph(source)
            staged[source].remove((s, p, o))
        plan, report, transforms = self.m.transforms.preview_graph(staged, removing=ref)
        # Estimation runs outside the lock. A concurrent reload must not
        # pair the old confirmation with work or outputs from another plan.
        with self.m.transforms.lock:
            self.m.transforms._check_candidate(state, expect["graph_revision"])
        current = state["plan"] or {}
        return {
            "stream": {"source_id": source_id, "stream_name": stream_name, "stream_uri": ref,
                       "engine_id": expect["engine_id"], "registered": registered},
            "readings": info,
            "deletion": active.to_dict() if active is not None else None,
            "graph": {
                "remove": [{"graph": str(g), "subject": str(s), "predicate": str(p), "object": str(o)}
                           for g, s, p, o in found["remove"]],
                "points": found["points"],
            },
            "canonical": self._chain(current, ref),
            "transforms": transforms,
            "drivers": self.drivers(source_id),
            "notice": GAP_NOTICE,
            "expect": expect,
        }

    @staticmethod
    def _chain(plan: dict, ref: str) -> list[dict[str, str]]:
        """The canonical replacement stages over ``ref``, raw first: each
        stage's stream and the transform and port that publish it. Only the
        named stream is ever deleted; the chain shows what reads through it."""
        links = {}
        for instance in plan.get("instances", ()):
            for port, source in annotation(instance, "replaces").items():
                links[source] = {"stream": instance["outputs"][port], "transform": instance["template"],
                                 "port": port}
        chain, current, seen = [], ref, set()
        while current in links and current not in seen:
            seen.add(current)
            chain.append(links[current])
            current = links[current]["stream"]
        return chain

    # ----- deletion -----

    def delete(self, *, source_id: str, stream_name: str, request_id: str | None = None,
               expect: dict | None = None, timeout: float = STEP_TIMEOUT) -> Deletion:
        """Delete the stream and return its record; see the module overview.

        ``request_id`` makes the call safe to resend: the same ID returns the
        same record, resuming it if it is unfinished, and is refused for a
        different stream. A deletion that failed is resumed by any later
        ``delete`` of the stream, with the identity it recorded.

        ``expect`` is a preview's ``expect``. Its identity must still hold,
        or ``StreamIdentityChanged`` is raised; a changed graph revision or
        plan digest raises ``PreviewStale`` with a fresh preview. Without
        ``expect`` the deletion uses the current impact. Either way the
        recorded ID binds every later step.

        A step that fails marks the record ``failed`` with the reason and
        keeps the stream blocked; the record is returned, not raised.
        """
        ref = str(compute_stream_uri(source_id, stream_name))
        self._refuse_owned(source_id, stream_name, ref)
        with self.m.transforms.lock:
            record = self._existing(request_id, ref)
            if record is None:
                self.m.transforms._settle()
                current = self._identity(ref)
                self.m._current_refs()
                if ref not in self.m._stream_refs and current["engine_id"] is None:
                    raise LookupError(f"no registered stream {source_id}/{stream_name}")
                if expect is not None:
                    seen = (expect.get("engine_id"), expect.get("deletions"))
                    # A stream can receive its first reading after preview.
                    # Its URI is still required even without an engine ID.
                    if (expect.get("stream_uri") != ref or seen[1] != current["deletions"]
                            or (seen[0] is not None and seen[0] != current["engine_id"])):
                        raise StreamIdentityChanged(
                            f"{source_id}/{stream_name} is no longer the stream the preview showed; "
                            "nothing was deleted")
                    if (expect.get("graph_revision"), expect.get("plan")) != (
                            current["graph_revision"], current["plan"]):
                        raise PreviewStale(self.preview(source_id=source_id, stream_name=stream_name))
                record = self.lifecycle.begin(
                    request_id=request_id or uuid.uuid4().hex, stream_uri=ref, source_id=source_id,
                    stream_name=stream_name, engine_id=current["engine_id"],
                )
            return self._run(record, timeout)

    def _existing(self, request_id: str | None, ref: str) -> Deletion | None:
        """The record a request continues: its own, or the stream's active one."""
        if request_id is not None:
            record = self.lifecycle.get(request_id)
            if record is not None:
                if record.stream_uri != ref:
                    raise ValueError(f"deletion request {request_id!r} was made for another stream")
                return record
        active = self.lifecycle.active(ref)
        if active is not None and request_id is not None:
            # Commit this ID before resuming work or acknowledging it. If
            # the reply is lost a retry must follow the original deletion.
            self.lifecycle.remember(request_id, active)
        return active

    def _run(self, record: Deletion, timeout: float) -> Deletion:
        """Finish ``record`` from its last step. Call with the semantic lock held.

        A completed deletion has nothing left to do, unless its registration
        came back through a raw graph write the server could not see coming
        (a ``WHERE``-bound template or a ``LOAD``): then this removes it
        again and reconciles, so a repeated ``delete`` repairs the graph.
        """
        if record.status == DELETED:
            removal = self.m.graph_store.stream_registration(record.stream_uri)["remove"]
            if removal:
                logger.warning("removing %d triple(s) that registered deleted stream %s/%s again",
                               len(removal), record.source_id, record.stream_name)
                self.m.graph_store.remove_quads(removal)
                self.m._sync_stream_refs_from_graph()
                self.m.transforms.submit()
            return record
        if record.status not in (DELETING, FAILED):
            return record
        if record.status == FAILED:
            record = self.lifecycle.update(record, status=DELETING, error=None)
        step = STEPS.index(record.step)
        try:
            if step < 1:
                record = self._settle_identity(record, timeout)
                if record.status == WITHDRAWN:
                    raise StreamIdentityChanged(record.error)
                removal = self.m.graph_store.stream_registration(record.stream_uri)["remove"]
                self.m.graph_store.remove_quads(removal)
                self.m._sync_stream_refs_from_graph()
                record = self.lifecycle.update(record, step="graph")
            if step < 2:
                self.m.transforms.submit()
                record = self.lifecycle.update(record, step="plan")
            if step < 3:
                self._retire(record, timeout)
                record = self.lifecycle.update(record, step="retired", status=DELETED, deleted_at=_now())
        except StreamIdentityChanged:
            raise
        except Exception as error:
            logger.warning("deleting %s/%s stopped at %s: %s", record.source_id, record.stream_name,
                           record.step, error)
            record = self.lifecycle.update(record, status=FAILED, error=f"{type(error).__name__}: {error}")
        return record

    def _settle_identity(self, record: Deletion, timeout: float) -> Deletion:
        """Let writes admitted before the block reach the engine and apply,
        then confirm the stream still has the recorded ID. A stream with no
        ID when the deletion began may have gained one from those writes:
        that is the same registration, so the deletion adopts it."""
        self.lifecycle.drain(record.stream_uri, timeout)
        engine = self.m.core.engine
        accepted = engine.status()["accepted"]
        snapshot = self._published(Receipt(accepted), timeout) if accepted else None
        current = self._engine_id(record.stream_uri, snapshot)
        if record.engine_id is None and current is not None:
            return self.lifecycle.update(record, engine_id=current)
        if current != record.engine_id:
            return self.lifecycle.withdraw(
                record, f"the stream is engine stream {current}, not {record.engine_id}: nothing was deleted")
        return record

    def _retire(self, record: Deletion, timeout: float) -> None:
        """Retire the recorded engine stream, once. Nothing to do for a
        registration that was never written."""
        if record.engine_id is None:
            return
        engine = self.m.core.engine
        try:
            receipt = engine.retire(f"stream-delete:{record.request_id}",
                                    {record.stream_uri: record.engine_id}, source="acquirium")
        except Refused:
            # Resent after Escapement forgot the request: if the name no
            # longer has the recorded ID, the earlier attempt retired it,
            # since writes are blocked and nothing else retires sources.
            if self._engine_id(record.stream_uri) != record.engine_id:
                return
            raise
        self._published(receipt, timeout)

    def _published(self, receipt: Receipt, timeout: float):
        """Wait until the request of ``receipt`` is published, and return a
        snapshot that holds it.

        A resent request returns its first receipt, whose epoch history may
        since have pruned; Escapement refuses a snapshot there. An epoch
        before the retention point was published long ago, so the latest
        snapshot holds the request.
        """
        try:
            return self.m.core.wait(receipt, timeout=timeout, derived=False)
        except Refused:
            return self.m.core.engine.snapshot()

    # ----- recovery and undelete -----

    def recover(self) -> None:
        """Resume every deletion that is still ``deleting`` or ``failed``.

        The blocks themselves were restored when the ledger was opened,
        before the server accepted any request; this only finishes the work.
        """
        for record in self.lifecycle.listing():
            if record.status not in (DELETING, FAILED):
                continue
            try:
                with self.m.transforms.lock:
                    result = self._run(record, STEP_TIMEOUT)
                logger.info("resumed deletion of %s/%s: %s", record.source_id, record.stream_name,
                            result.status)
            except Exception:
                logger.exception("could not resume deletion of %s/%s", record.source_id, record.stream_name)

    def recover_in_background(self) -> threading.Thread:
        thread = threading.Thread(target=self.recover, name="stream-deletion-recovery", daemon=True)
        thread.start()
        return thread

    def undelete(self, *, source_id: str, stream_name: str, deletion: str | None = None,
                 request_id: str | None = None) -> Deletion:
        """Lift a completed deletion's suspension so drivers can report the
        stream again. Restores nothing: the next registration and write
        start a new, empty stream.

        ``deletion`` names the deletion request being lifted, as a listing
        shows it; a request naming any other deletion is refused, so a
        stale undelete cannot lift a later deletion. ``request_id`` makes a
        resend return the same record.
        """
        ref = str(compute_stream_uri(source_id, stream_name))
        with self.m.transforms.lock:
            if request_id is not None:
                done = self.lifecycle.undeleted_by(request_id)
                if done is not None:
                    if done.stream_uri != ref:
                        raise ValueError(f"undelete request {request_id!r} was made for another stream")
                    return done
            if deletion is not None:
                earlier = self.lifecycle.get(deletion)
                if earlier is not None and earlier.stream_uri != ref:
                    raise ValueError(f"deletion {deletion!r} was for another stream")
                if (earlier is not None and earlier.status == UNDELETED
                        and (request_id is None or earlier.undelete_request_id == request_id)):
                    return earlier
            active = self.lifecycle.active(ref)
            if active is None:
                raise LookupError(f"{source_id}/{stream_name} is not deleted")
            if deletion is not None and active.request_id != deletion:
                raise StaleLifecycleRequest(
                    f"{source_id}/{stream_name}'s current deletion is {active.request_id}, not {deletion}; "
                    "nothing was undeleted")
            if active.status != DELETED:
                raise ValueError(
                    f"{source_id}/{stream_name} is {active.status}: only a completed deletion can be "
                    "undeleted; repeat the delete to finish it first")
            return self.lifecycle.update(active, status=UNDELETED, undeleted_at=_now(),
                                         undelete_request_id=request_id)

    def listing(self, *, source_id: str | None = None) -> list[dict[str, Any]]:
        """Active deletions, ``Deleting``, ``Failed`` and ``Deleted``, with
        the drivers that report their source."""
        out = []
        for record in self.lifecycle.listing(source_id=source_id):
            item = record.to_dict()
            item["drivers"] = self.drivers(record.source_id)
            out.append(item)
        return out

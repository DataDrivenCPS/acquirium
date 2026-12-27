"""Recomputing a transform's history: preview, admission and status.

A recomputation asks Escapement to evaluate a transform's windows again
over chosen time ranges, whether or not their inputs changed: after the
function's code or environment changed outside the plan, say. Escapement
does the work (``docs/freshness.md`` in Escapement, "Recomputation"); this
module names it in Acquirium's terms and keeps a confirmation honest:

1. **Resolve.** A transform name and optional scopes become Escapement
   instances ``(name, scope)`` of the adopted plan; no scopes means every
   instance the transform has. An unknown transform or scope is refused.
   Ranges are ``(start, end)`` pairs of nanoseconds or ISO datetimes,
   either end ``None`` for no bound, and no ranges means all history.
2. **Preview.** Escapement counts what the request would evaluate,
   per instance (``Engine.preview_recompute``). Nothing changes and no
   lock is held while a user reads it. The preview records the graph
   revision and plan digest it resolved against.
3. **Admit.** Under the semantic lock (``Transforms.lock``), the
   confirmation's ``expect`` is checked in three steps. The request must
   ask for the selection the preview showed: the same transform, scopes
   and ranges once normalized, or ``RecomputeSelectionMismatch`` refuses
   it, so a confirmation never covers other work. Every instance the
   preview named must still be the one installed then, or
   ``RecomputeTargetChanged`` refuses the request: the work the user
   confirmed no longer exists, and a new instance under the name, even
   with the same definition, is not it. Then the graph revision and plan
   digest must still match, or ``RecomputePreviewStale`` carries a fresh
   preview: scopes resolved for a preview of 30 instances never quietly
   become 130. A request without ``expect`` is resolved as it arrives.
   The request then goes to Escapement under its request ID, which makes
   a resend the same request.
4. **Status.** Escapement keeps each request's progress durably by its
   ID, across restarts (``Engine.recomputation``); this module reports it
   with scopes in place of instance pairs.
"""
from __future__ import annotations

import hashlib
import json
import uuid
from typing import Any

from escapement import Timeout

from acquirium.internals.ranges import merged_ranges, ranges_ns

#: The Escapement request source of every recomputation Acquirium sends.
SOURCE = "acquirium"
#: The longest a single status call waits on the server; a client waiting
#: longer calls again.
MAX_WAIT = 30.0


class RecomputePreviewStale(Exception):
    """The graph or the transform plan changed since the preview a
    recomputation was confirmed from. ``preview`` is a fresh one."""

    code = "recompute_preview_stale"

    def __init__(self, preview: dict):
        super().__init__("the graph or the transform plan changed since the preview; review it again")
        self.preview = preview


class RecomputeSelectionMismatch(Exception):
    """A confirmation's ``expect`` came from a preview of another selection:
    another transform, other scopes or other ranges. Nothing was
    admitted."""

    code = "recompute_selection_mismatch"


class RecomputeTargetChanged(Exception):
    """An instance a preview named was removed, or replaced under the same
    name, before the recomputation was confirmed. Nothing was admitted."""

    code = "recompute_target_changed"


def _span(pair) -> list:
    return [pair[0], pair[1]]


def _scopes(scopes):
    """Materialize a selection once for both identity checks and work resolution."""
    if isinstance(scopes, (str, bytes)):
        raise ValueError("scopes must be a collection of scope names")
    return None if scopes is None else sorted(set(scopes))


def _selection(name: str, scopes, pairs) -> dict[str, Any]:
    """The selection a preview shows and its confirmation must repeat, in
    one form for every way of writing it: scopes sorted and unique, or
    ``None`` for all; ranges sorted with overlapping and touching ones
    merged, or ``None`` for all history, which a single range open at both
    ends also means."""
    return {
        "transform": name,
        "scopes": scopes,
        "ranges": merged_ranges(pairs),
    }


def _describe(selection) -> str:
    """A selection, as a refusal names it."""
    if not isinstance(selection, dict):
        return "no recorded selection"
    scopes = "every scope" if selection.get("scopes") is None else f"scopes {selection['scopes']}"
    ranges = "all history" if selection.get("ranges") is None else f"ranges {selection['ranges']}"
    return f"{selection.get('transform')!r} over {scopes} and {ranges}"


class Recomputations:
    """The server's recomputations: see the module overview."""

    def __init__(self, manager):
        self.m = manager

    def _identity(self) -> dict[str, Any]:
        """What a confirmation must still find: the graph revision and the
        plan digest scopes were resolved against."""
        return {
            "graph_revision": self.m.graph_store.graph_status()["source_version"],
            "plan": self.m.transforms.plan_digest(),
        }

    def _targets(self, name: str, scopes) -> dict[str, str]:
        """An identity for each scope's installed instance of ``name``: a
        digest of its template's definition, its own row without
        annotations, and the epoch its row in Escapement's plan began. A
        redefinition changes it, and so does removing the instance and
        installing it again, even unchanged, since its row then begins
        again; another transform's install does not. A scope with no
        instance is left out."""
        plan = self.m.transforms.state["plan"] or {}
        template = next((t for t in plan.get("templates", ()) if t["id"] == name), None)
        rows = self.m.transforms.state["instances"]
        # Rows active now, by key; history the snapshot can see, so an
        # instance removed and added again has a later `since`.
        since = {
            row["key"]: row["since"]
            for row in self.m.core.engine.snapshot().plan_versions(template=name)["instances"]
            if row["template"] == name and row["until"] is None
        }
        found = {}
        for scope in scopes:
            row = rows.get((name, scope))
            if row is None or template is None:
                continue
            identity = {
                "definition": template["definition"],
                "instance": {k: v for k, v in row.items() if k != "annotations"},
                "since": since.get(scope),
            }
            text = json.dumps(identity, sort_keys=True, separators=(",", ":"), default=str)
            found[scope] = hashlib.sha256(text.encode()).hexdigest()[:16]
        return found

    def _instances(self, name: str, scopes) -> list[tuple[str, str]]:
        """The instances of transform ``name`` in the adopted plan, those of
        ``scopes`` or all of them. Raises ``LookupError`` for a transform with
        no instance, or a scope it does not have."""
        instances = self.m.transforms.state["instances"]
        if scopes is None:
            scopes = sorted(key for template, key in instances if template == name)
            if not scopes:
                raise LookupError(f"transform {name!r} has no installed instance to recompute")
        if not scopes:
            raise ValueError("no scopes were given: leave scopes out to recompute every instance")
        missing = [scope for scope in scopes if (name, scope) not in instances]
        if missing:
            raise LookupError(f"transform {name!r} has no instance for scope(s) {missing}")
        return [(name, scope) for scope in scopes]

    def preview(self, name: str, scopes=None, ranges=None) -> dict[str, Any]:
        """What recomputing ``name`` would do, changing nothing; its
        ``expect`` confirms it (``recompute``)."""
        ranges = ranges_ns(ranges)
        scopes = _scopes(scopes)
        with self.m.transforms.lock:
            self.m.transforms._settle()
            state = self.m.transforms.state
            expect = self._identity()
            instances = self._instances(name, scopes)
            expect["targets"] = self._targets(name, [scope for _, scope in instances])
            expect["selection"] = _selection(name, scopes, ranges)
        found = self.m.core.engine.preview_recompute(instances, ranges)
        # Estimation runs outside the lock. A concurrent reload must not
        # pair the old confirmation with work or outputs from another plan.
        with self.m.transforms.lock:
            self.m.transforms._check_candidate(state, expect["graph_revision"])
        outputs = state["instances"]
        rows = []
        for (_, scope), row in sorted(found["instances"].items()):
            rows.append({
                "scope": scope,
                **row,
                "outputs": outputs.get((name, scope), {}).get("outputs", {}),
                "downstream": [{"transform": t, "scope": s} for t, s in row["downstream"]],
            })
        # Each reader the recomputation may reach, with the windows it may
        # evaluate: merged over every path by Escapement, so a reader is
        # counted once however many of the scopes it reads.
        downstream = []
        for (template, key), row in sorted(found["downstream"].items()):
            downstream.append({
                "transform": template,
                "scope": key,
                **row,
                "outputs": outputs.get((template, key), {}).get("outputs", {}),
                "via": [{"transform": t, "scope": s} for t, s in row["via"]],
            })
        potential = [row["potential"] for row in rows] + [row["potential"] for row in downstream]
        return {
            "transform": name,
            "ranges": None if ranges is None else [_span(r) for r in ranges],
            "base": found["base"],
            "instances": rows,
            "downstream": downstream,
            "windows": sum(row["windows"] + row["pending_windows"] for row in rows),
            "potential_windows": sum(p["windows"] for p in potential),
            "expect": expect,
        }

    def recompute(self, name: str, scopes=None, ranges=None, *, request_id: str | None = None,
                  expect: dict | None = None) -> dict[str, Any]:
        """Admit a recomputation and return its status.

        ``expect`` is a preview's. Another selection than it showed raises
        ``RecomputeSelectionMismatch``; an instance it named that was
        removed or replaced, even by an identical one, raises
        ``RecomputeTargetChanged``; otherwise a changed graph revision or
        plan digest raises ``RecomputePreviewStale`` with a fresh preview.
        Nothing is admitted in any of these cases. A resend
        under ``request_id`` returns the same request. Escapement refuses
        ranges that are empty or reversed, and a request naming only a
        failed instance, whose retry resumes its work.
        """
        pairs = ranges_ns(ranges)
        scopes = _scopes(scopes)
        if request_id is None:
            request_id = uuid.uuid4().hex
        elif not request_id:
            raise ValueError("request_id must not be empty")
        engine = self.m.core.engine
        with self.m.transforms.lock:
            self.m.transforms._settle()
            if expect is not None:
                if expect.get("selection") != _selection(name, scopes, pairs):
                    raise RecomputeSelectionMismatch(
                        f"this preview was of {_describe(expect.get('selection'))}, not of "
                        f"{_describe(_selection(name, scopes, pairs))}; nothing was recomputed. "
                        "Preview the selection you mean to submit.")
                # Check for replacements first. A fresh estimate cannot authorize a different instance.
                self._check_targets(name, expect.get("targets"))
            if expect is not None and (expect.get("graph_revision"), expect.get("plan")) != tuple(
                    self._identity().values()):
                stale = True
            else:
                stale = False
                instances = self._instances(name, scopes)
                # Admitted under the lock, so no install can change the plan
                # between resolving the scopes and Escapement taking them.
                engine.recompute(request_id, instances, pairs, source=SOURCE)
        # Release the plan lock before estimating the new selection.
        if stale:
            raise RecomputePreviewStale(self.preview(name, scopes, pairs))
        return self.status(request_id)

    def _check_targets(self, name: str, targets: dict | None) -> None:
        """Raise ``RecomputeTargetChanged`` if an instance in ``targets``, a
        preview's identities by scope, is gone or has another identity."""
        if not targets:
            return
        now = self._targets(name, list(targets))
        removed = sorted(scope for scope in targets if scope not in now)
        replaced = sorted(scope for scope, digest in targets.items()
                          if scope in now and now[scope] != digest)
        if removed or replaced:
            parts = []
            if removed:
                parts.append(f"removed: {removed}")
            if replaced:
                parts.append(f"replaced under the same name: {replaced}")
            raise RecomputeTargetChanged(
                f"transform {name!r} changed since the preview ({'; '.join(parts)}); "
                "nothing was recomputed. Preview it again.")

    def status(self, request_id: str, wait: float | None = None) -> dict[str, Any]:
        """The recomputation's progress. With ``wait``, first waits up to
        that many seconds (at most ``MAX_WAIT``) for it to finish; a wait
        that runs out returns the progress then, and the work goes on."""
        engine = self.m.core.engine
        found = None
        if wait:
            try:
                found = engine.wait_recomputation(request_id, min(wait, MAX_WAIT), source=SOURCE)
            except Timeout:
                found = None
        if found is None:
            found = engine.recomputation(request_id, source=SOURCE)
        instances = []
        for (transform, scope), row in sorted(found["instances"].items()):
            instances.append({
                "transform": transform,
                "scope": scope,
                **row,
                "held_by": [{"transform": t, "scope": s} for t, s in row["held_by"]],
            })
        return {
            "request_id": request_id,
            "sequence": found["sequence"],
            "applied": found["applied"],
            "epoch": found["epoch"],
            "state": found["state"],
            "instances": instances,
        }

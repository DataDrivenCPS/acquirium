"""Pausing and resuming a transform.

A pause stops every evaluation of one transform, all its scopes, until it
is resumed; Escapement does the work (``docs/freshness.md`` in Escapement,
"Pausing"), and this module names it in Acquirium's terms:

1. **Admit.** The request goes straight to Escapement, whose admission
   checks the name against the plan in force after every request before
   it, an install's pending activation included, and refuses a name with
   no template there; that refusal is ``LookupError`` here. The call then
   waits until the source epoch that applies the request has committed:
   from then on the pause is in the store, restored before any evaluation
   when the server restarts. No Acquirium lock is taken. An install holds
   ``Transforms.lock`` while it waits for its builds, and a pause must
   reach the build it started.
2. **Take effect.** Passes that were already evaluating the transform
   finish and publish; the pause reads ``pausing`` until they have, then
   ``paused``. ``wait`` blocks until then, as long as the caller asks,
   ``MAX_WAIT`` seconds a call at most. No new evaluation of the transform
   starts after the pause applied.
3. **While paused.** Writes are accepted; the transform's scopes fall
   behind and its readers are held behind it (``describe``'s ``paused`` and
   ``held`` reasons). Reloads, redefinitions, rebinds and new scopes keep
   the pause. Removing the transform from the configuration ends it, and
   a transform installed again under the name starts unpaused.
4. **Resume.** Admitted and applied the same way, without waiting for the
   catch-up the build passes then do.

Pausing a paused transform, and resuming one that is not, change nothing
and succeed.
"""
from __future__ import annotations

import uuid
from typing import Any

from escapement import NotFound, Refused, Timeout

#: The Escapement request source of every pause and resume Acquirium sends.
SOURCE = "acquirium"
#: The longest a single pause call waits on the server for in-flight work.
MAX_WAIT = 30.0
#: How long admission waits for the epoch that applies the request.
APPLY_TIMEOUT = 30.0


class UnknownTransform(LookupError):
    """No installed calculation can answer this pause request."""


class Pauses:
    """The server's paused transforms: see the module overview."""

    def __init__(self, manager):
        self.m = manager

    def _send(self, name: str, request) -> None:
        """Admit ``request`` (the engine's pause or resume) for ``name`` and
        wait for the epoch that applies it. Raises ``LookupError`` when the
        plan the request would apply under has no such template."""
        try:
            receipt = request(uuid.uuid4().hex, name, source=SOURCE)
        except Refused as error:
            if "is not a template" not in str(error):
                raise
            if name in self.m.transforms.state["transforms"]:
                raise UnknownTransform(f"transform {name!r} has no installed plan to pause") from None
            raise UnknownTransform(f"unknown transform {name!r}") from None
        self.m.core.engine.snapshot(after=receipt, derived=False, timeout=APPLY_TIMEOUT)

    def pause(self, name: str, wait: float | None = None) -> dict[str, Any]:
        """Pause transform ``name`` and return its status once the pause is
        applied: ``state`` is ``pausing`` while passes that were evaluating
        it publish, then ``paused``. With ``wait``, first waits up to that
        many seconds (at most ``MAX_WAIT``) for ``paused``."""
        self._send(name, self.m.core.engine.pause)
        return self.status(name, wait)

    def resume(self, name: str) -> dict[str, Any]:
        """Resume transform ``name`` once the resume is applied, without
        waiting for the work it lets go on."""
        self._send(name, self.m.core.engine.resume)
        return self.status(name)

    def status(self, name: str, wait: float | None = None) -> dict[str, Any]:
        """Whether ``name`` is paused: ``state`` ``running``, ``pausing`` or
        ``paused``, with ``since``, the epoch that paused it. With ``wait``,
        first waits up to that many seconds (at most ``MAX_WAIT``) while it
        is ``pausing``."""
        engine = self.m.core.engine
        if wait:
            try:
                engine.wait_paused(name, min(wait, MAX_WAIT))
            except (Timeout, NotFound):
                pass
        found = engine.pauses().get(name)
        if found is None:
            # Absence from the pause registry alone cannot establish that
            # a name exists. An install may have published before adoption.
            names, pending = self.m.transforms.installed()
            if pending:
                plan = engine.snapshot().plan() or {}
                names = [row["id"] for row in plan.get("templates", ())]
            if name not in names:
                raise UnknownTransform(f"unknown transform {name!r}")
            return {"transform": name, "state": "running", "since": None}
        return {"transform": name, "state": found["state"], "since": found["since"]}

    def all(self) -> dict[str, dict[str, Any]]:
        """Every paused transform's ``state`` and ``since``."""
        return self.m.core.engine.pauses()

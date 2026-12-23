"""Install the configuration's transforms and actors: the only way to deploy.

The ``[[transforms]]`` and ``[[actors]]`` entries of the server's configuration
state what should run. Each entry's ``spec = "file.py:target"`` names a
module-level instance or a list of them; ``spec`` is an entry's only key.
Queries declared with ``aq.Query()`` can name classes and quantity kinds by
text; ``load`` resolves them in process, against the manager's graph and
resolver (``ManagerReads``), so a reload never calls the server over HTTP.

``reload`` reads the entries, builds every declaration, and installs exactly
that set. Loading failures leave the old configuration intact. Output
registrations may survive a failed plan install. Once the plan publishes,
each actor starts independently and a retry keeps healthy children. The server runs it at startup and for
``acquirium reload``; one lock keeps two reloads from interleaving.
"""

from __future__ import annotations

from collections.abc import Mapping
import logging
from pathlib import Path
from threading import Lock

from acquirium.Server.config import load_target
from acquirium.declarations import bind_queries
from acquirium.registration import ManagerReads

log = logging.getLogger(__name__)
_reloading = Lock()


def _entries(config, section):
    entries = config.get(section, [])
    if not isinstance(entries, list) or any(not isinstance(entry, Mapping) for entry in entries):
        raise ValueError(f"configuration must list [[{section}]] tables")
    for entry in entries:
        spec = entry.get("spec")
        if not isinstance(spec, str) or not spec:
            raise ValueError(f"each [[{section}]] entry needs a spec = \"file.py:target\"")
        # Constants belong in the declaring file; a key here would be ignored.
        if extra := sorted(entry.keys() - {"spec"}):
            raise ValueError(
                f"[[{section}]] {spec}: unknown key(s) {', '.join(extra)}; "
                "an entry only names its instances with spec"
            )
    return entries


def load(config, reads, section, kinds):
    """The declarations ``[[section]]`` lists, as instances of ``kinds``.

    Each is bound to ``reads``, the server's ``ManagerReads``, so text in
    its queries is resolved. Raises on the first entry that cannot be loaded
    or bound, naming it.
    """
    directory = Path(config.get("__config_dir", Path.cwd()))
    found = []
    for entry in _entries(config, section):
        spec = entry["spec"]
        try:
            target = load_target(spec, base_dir=directory)
            items = [target] if isinstance(target, kinds) else target
            if not isinstance(items, (list, tuple)) or any(not isinstance(item, kinds) for item in items):
                names = " or ".join(kind.__name__ for kind in kinds)
                raise ValueError(f"must name a module-level {names} instance or a list of them")
            # Queries declared with aq.Query() name classes and quantity
            # kinds by text; resolve them once here, against the server's
            # graph, before anything compiles or compares them.
            items = [bind_queries(item, reads) for item in items]
        except Exception as error:
            raise ValueError(f"[[{section}]] {spec}: {error}") from error
        found.extend(items)
    return found


def reload(manager, actors, config, *, dry_run=False):
    """Install exactly the configured transforms and actors, or report what that would change.

    Returns ``{"transforms": ..., "actors": ...}``: the transforms' report from
    ``Transforms.apply`` and the actors' from ``ActorSupervisor.reconcile``.
    Both sections are loaded and checked before either is installed. Transforms
    install first, since an actor may read their outputs, after the actors'
    output streams are registered, since a transform may read those. Each
    actor then starts in its own process; one that fails to start is listed
    under the actors' ``failed`` with its error, and the rest still start.
    When the transform plan is accepted but not yet published, the actors are
    left as they are and reported as ``{"pending": True}``.
    """
    from acquirium.actors import Actor
    from acquirium.declarations import CanonicalTransform, Transform

    with _reloading:
        reads = ManagerReads(manager)
        transforms = load(config, reads, "transforms", (Transform, CanonicalTransform))
        configured = load(config, reads, "actors", (Actor,))
        # Check the actors (names, captured files) before changing any transform.
        planned = actors.reconcile(configured, dry_run=True)
        if dry_run:
            return {"transforms": manager.apply_transforms(transforms, dry_run=True), "actors": planned}
        # Serialize only with snapshot catch-up. Other graph edits can
        # still invalidate compilation. Release before children call us.
        with manager.transforms.configuration:
            if configured:
                # Registering is idempotent; it gives each output its unit and kind.
                manager.register_actor_outputs([
                    {"source_id": actor.source_id, "stream_name": port, "value_kind": spec.value_kind,
                     **({"unit": spec.unit} if spec.unit else {}),
                     **({"quantity_kind": spec.quantity_kind} if spec.quantity_kind else {})}
                    for actor in configured for port, spec in type(actor).outputs.items()
                ])
            # Actor setup reads a published epoch. Unrelated historical work
            # must not prevent the child from restoring its checkpoint.
            result = manager.apply_transforms(transforms, built=not configured)
        # The new actors can read the new plan's outputs. While its publication
        # is pending, keep the current actors running; retrying the same reload
        # adopts the accepted plan and then reconciles its actors.
        if "receipt" in result:
            return {"transforms": result, "actors": {"pending": True}}
        return {"transforms": result, "actors": actors.reconcile(configured)}

"""Install the configuration's apps: the only way to deploy.

The ``[[apps]]`` entries of the server's configuration state what should run.
Each entry's ``spec = "file.py:target"`` names a module-level instance or a
list of them; ``spec`` is an entry's only key. Queries declared with
``aq.Query()`` can name classes and quantity kinds by text; ``load`` resolves
them in process, against the manager's graph and resolver (``ManagerReads``),
so a reload never calls the server over HTTP.

``reload`` reads the entries, builds every declaration, and installs exactly
that set: apps no longer listed are removed. It is all or nothing. When any
entry fails to load or build, or the plan would leave an input ambiguous,
nothing changes and the error propagates, so a typo never removes a working
app. The server runs it at startup and for ``acquirium reload``; one lock
keeps two reloads from interleaving.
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


def reload(manager, config, *, dry_run=False):
    """Install exactly the configured apps, or report what that would change.

    Returns ``{"apps": ...}``, the report from ``Apps.apply``.
    """
    from acquirium.declarations import App, Canonical

    with _reloading:
        reads = ManagerReads(manager)
        apps = load(config, reads, "apps", (App, Canonical))
        return {"apps": manager.apply_apps(apps, dry_run=dry_run)}

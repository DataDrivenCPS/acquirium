"""Install the configuration's transforms and actors: the only way to deploy.

The ``[[transforms]]`` and ``[[actors]]`` entries of the server's configuration
state what should run. Each entry's ``spec = "file.py:target"`` names a
module-level instance or a list of them; ``spec`` is an entry's only key.
Queries declared with ``aq.Query()`` can name classes and quantity kinds by
text; ``load`` resolves them in process, against the manager's graph and
resolver (``ManagerReads``), so a reload never calls the server over HTTP.

``reload`` reads the entries, builds every declaration, and installs exactly
that set: transforms and actors no longer listed are removed. The server runs
it at startup and for ``acquirium reload``; one lock keeps two reloads from
interleaving. Work moves through it in this order:

1. Load every entry, recording each declaration's location, the canonical
   form of its entry's spec (``Server.config.declaration_location``).
2. Refuse two declarations of one kind with the same name.
3. Compare each name already installed with its recorded location. A
   different location is a declaration conflict: by default the whole
   reload is refused, so a colleague's transform or actor is never
   replaced by accident. ``allow_replacement`` accepts every conflict of
   this one reload, with a warning.
4. Register the actors' output streams, install the transforms, then
   reconcile the actors. The new locations are recorded only by a
   successful install: a transform's with its published plan (a template
   annotation, which recomputes nothing), an actor's once it has started.

Steps 1–3 change nothing, and neither does a transform that fails to
compile in step 4. A failure raises ``DeploymentError``, whose ``stage``
says what happened: ``rejected`` when nothing changed, ``failed`` when
changes had begun or cannot be ruled out. Its report lists what remains
installed and running. A transform plan accepted by the engine but not yet
published is not a failure: the result carries its receipt, the current
actors keep running, and retrying the same reload adopts the plan before
reconciling the actors.
"""

from __future__ import annotations

import ast
from collections.abc import Mapping
from dataclasses import dataclass
import logging
from pathlib import Path
from threading import Lock
import traceback

from acquirium.Server.config import declaration_imports, declaration_location, load_target, split_spec
from acquirium.declarations import bind_queries
from acquirium.registration import ManagerReads

log = logging.getLogger(__name__)
reload_lock = Lock()

KINDS = {"transforms": "transform", "actors": "actor"}


@dataclass(frozen=True)
class Configured:
    """One declaration a configuration entry produced, with where it came from."""

    kind: str
    item: object
    spec: str
    location: str

    @property
    def name(self) -> str:
        return self.item.name


class DeploymentError(Exception):
    """A reload that did not install the configuration.

    ``code`` classifies it (``declaration_conflict``, ``duplicate_declaration``,
    ``invalid_declaration`` or ``deployment_failed``). ``stage`` is
    ``rejected`` when nothing changed, or ``failed`` when changes had begun
    or could not be ruled out; ``changes`` then lists what had happened.
    ``declaration`` describes the configured declaration at fault, when one
    is, and ``conflicts`` every declaration conflict. ``deployment`` is
    filled in by ``reload`` with what remains installed and running.
    """

    def __init__(self, message, *, code, stage="rejected", declaration=None, conflicts=(),
                 changes=(), deployment=None):
        super().__init__(message)
        self.code, self.stage = code, stage
        self.declaration = declaration
        self.conflicts, self.changes = list(conflicts), list(changes)
        self.deployment = deployment

    def report(self) -> dict:
        """The JSON form the HTTP API, startup status and CLI share."""
        return {
            "error": self.code, "message": str(self), "stage": self.stage,
            "declaration": self.declaration, "conflicts": self.conflicts,
            "changes": self.changes, "deployment": self.deployment,
        }


def validate_structure(config, path):
    """Check table shapes before startup. Only reload imports Python code."""
    for section in ("transforms", "actors"):
        try:
            _entries(config, section)
        except ValueError as error:
            raise ValueError(f"{path}: {error}") from error


def _entries(config, section):
    entries = config.get(section, [])
    if not isinstance(entries, list):
        raise ValueError(f"configuration must list [[{section}]] tables")
    for index, entry in enumerate(entries, 1):
        if not isinstance(entry, Mapping):
            raise ValueError(f"[[{section}]] entry {index} must be a table with a spec")
        spec = entry.get("spec")
        # Constants belong in the declaring file; a key here would be ignored.
        if extra := sorted(entry.keys() - {"spec"}):
            raise ValueError(
                f"[[{section}]] {spec or index}: unknown key(s) {', '.join(extra)}; "
                "an entry only names its instances with spec. Put server settings under [server]."
            )
        if not isinstance(spec, str) or not spec:
            raise ValueError(f'[[{section}]] entry {index} needs a spec = "file.py:target"')
    return entries


def _source_line(path: Path | None, error: BaseException | None, target: str | None,
                 name: str | None) -> int | None:
    """The line of ``path`` that best explains ``error``.

    A syntax error names its own line. An error raised while the file ran
    names the deepest frame in that file. Otherwise, the declaration's own
    line: the ``name=`` keyword of the call that built it, or the top-level
    assignment to ``target``. None when the file cannot be read.
    """
    if path is None:
        return None
    if isinstance(error, SyntaxError) and error.filename and Path(error.filename).resolve() == path:
        return error.lineno
    if error is not None:
        frames = [frame for frame in traceback.extract_tb(error.__traceback__)
                  if frame.filename and Path(frame.filename).resolve() == path]
        if frames:
            return frames[-1].lineno
    try:
        tree = ast.parse(path.read_bytes(), str(path))
    except (OSError, SyntaxError, ValueError):
        return None
    for node in tree.body:
        targets = (node.targets if isinstance(node, ast.Assign)
                   else [node.target] if isinstance(node, ast.AnnAssign) else [])
        if not any(isinstance(item, ast.Name) and item.id == target for item in targets):
            continue
        if name is not None:
            for call in ast.walk(node):
                if isinstance(call, ast.Call) and any(
                    keyword.arg == "name" and isinstance(keyword.value, ast.Constant)
                    and keyword.value.value == name for keyword in call.keywords
                ):
                    return call.lineno
        return node.lineno
    return None


def describe(kind, spec, directory, config_file, error=None, *, name=None) -> dict:
    """The structured description of one configured declaration for an error report.

    Names the declaration's kind and name, its configuration entry and
    location, the configuration file listing it, the source line and its
    text, the underlying error, and, from the error's own fields when it
    has them, the input and scope at fault, what was expected and a remedy.
    """
    try:
        _, target, path = split_spec(spec, base_dir=directory)
        location = declaration_location(spec, base_dir=directory)
    except ValueError:
        target, path, location = None, None, spec
    line = _source_line(path, error, target, name)
    code = None
    if line is not None and path is not None:
        try:
            code = path.read_text().splitlines()[line - 1].strip()
        except (OSError, IndexError, UnicodeDecodeError):
            code = None
    return {
        "kind": kind, "name": name, "spec": spec, "location": location,
        "config": None if config_file is None else str(config_file),
        "file": None if path is None else str(path), "line": line, "code": code,
        "error": None if error is None else f"{type(error).__name__}: {error}",
        "input": getattr(error, "input", None), "scope": getattr(error, "scope", None),
        "expected": getattr(error, "expected", None),
        "remedy": getattr(error, "remedy", None) or _remedy(error, spec, directory),
    }


def _remedy(error, spec, directory):
    """A remedy for an entry that could not be loaded, when its cause is evident."""
    if error is None:
        return None
    if isinstance(error, SyntaxError):
        return "fix the syntax error at the line shown"
    if isinstance(error, ModuleNotFoundError):
        return f"install {error.name!r} in the server's Python environment"
    if isinstance(error.__cause__, AttributeError):
        return "define the target at the top level of the file, or correct the spec"
    if str(error).startswith("file not found"):
        return f"correct the path; a relative path resolves against {directory}"
    if "would import as" in str(error):
        # A file may not take an installed module's name (Server.config.load_target).
        return "give the file a name no installed module uses"
    return None


def load(config, reads, section, kinds, *, config_file=None):
    """The declarations ``[[section]]`` lists, as ``Configured`` entries of ``kinds``.

    Each is bound to ``reads``, the server's ``ManagerReads``, so text in
    its queries is resolved. Raises ``DeploymentError`` on the first entry
    that cannot be loaded or bound, naming it; nothing has changed then.
    """
    directory = Path(config.get("__config_dir", Path.cwd()))
    kind = KINDS[section]
    try:
        entries = _entries(config, section)
    except ValueError as error:
        raise DeploymentError(str(error), code="invalid_declaration") from error
    found = []
    for entry in entries:
        spec = entry["spec"]
        name = None
        try:
            target = load_target(spec, base_dir=directory)
            items = [target] if isinstance(target, kinds) else target
            if not isinstance(items, (list, tuple)) or any(not isinstance(item, kinds) for item in items):
                names = " or ".join(item.__name__ for item in kinds)
                raise ValueError(f"must name a module-level {names} instance or a list of them")
            # Queries declared with aq.Query() name classes and quantity
            # kinds by text; resolve them once here, against the server's
            # graph, before anything compiles or compares them.
            bound = []
            for item in items:
                name = item.name
                bound.append(bind_queries(item, reads))
            location = declaration_location(spec, base_dir=directory)
        except Exception as error:
            declaration = describe(kind, spec, directory, config_file, error, name=name)
            raise DeploymentError(
                f"[[{section}]] {spec}: {error}", code="invalid_declaration", declaration=declaration,
            ) from error
        found.extend(Configured(kind, item, spec, location) for item in bound)
    return found


def _duplicates(configured):
    """Refuse two declarations of one kind with one name, naming both entries."""
    seen = {}
    for entry in configured:
        first = seen.setdefault((entry.kind, entry.name), entry)
        if first is not entry:
            where = (f"{first.location} and {entry.location}" if first.location != entry.location
                     else f"{entry.location} twice")
            raise DeploymentError(
                f"two {entry.kind}s are named {entry.name!r}: {where}; each name must be declared once",
                code="duplicate_declaration",
                declaration={"kind": entry.kind, "name": entry.name, "spec": entry.spec,
                             "location": entry.location, "remedy": "rename one of them, or list it once"},
            )


def conflicts(configured, installed_transforms, known_actors) -> list[dict]:
    """Each configured name already installed from another location.

    ``installed_transforms`` and ``known_actors`` map installed names to
    their recorded locations, None when unrecorded (installed before
    locations were kept). An unrecorded location is a conflict too: it may
    belong to anyone, so it is never attributed to the proposal silently.
    """
    recorded = {"transform": installed_transforms, "actor": known_actors}
    found = []
    for entry in configured:
        installed = recorded[entry.kind]
        if entry.name in installed and installed[entry.name] != entry.location:
            found.append({"kind": entry.kind, "name": entry.name,
                          "installed": installed[entry.name], "proposed": entry.location})
    return sorted(found, key=lambda item: (item["kind"], item["name"]))


def state(manager, actors, configured=None) -> dict:
    """What is installed and running now, for a report: the adopted transforms,
    whether a later plan is pending, and the running and stopped actors.

    An actor is stopped when it is configured, or has a checkpoint on this
    server, but is not running. Never waits for an install.
    """
    names, pending = manager.transforms.installed()
    running = actors.running()
    wanted = actors.known() | {entry.name for entry in configured or () if entry.kind == "actor"}
    failures = actors.failures.copy()
    status = {"running": running, "stopped": sorted((wanted | failures.keys()) - set(running))}
    if failures:
        status["failed"] = failures
    return {"transforms": names, "pending": pending, "actors": status}


def reload(manager, actors, config, *, dry_run=False, allow_replacement=False, config_file=None):
    """Install exactly the configured transforms and actors, or report what that would change.

    Returns ``{"transforms": ..., "actors": ..., "conflicts": [...]}``: the
    transforms' report from ``Transforms.apply``, the actors' from
    ``ActorSupervisor.reconcile`` and the declaration conflicts found, which
    an installed result has accepted. Both sections are loaded and checked
    before either is installed. Transforms install first, since an actor may
    read their outputs, after the actors' output streams are registered,
    since a transform may read those; an actor whose callbacks cannot start
    is reported individually while healthy children keep running.

    ``allow_replacement`` accepts this reload's declaration conflicts; the
    next reload checks again. ``config_file`` is named in error reports.
    Raises ``DeploymentError`` with the deployment state filled in.
    """
    from acquirium.actors import Actor
    from acquirium.declarations import CanonicalTransform, Transform

    # Loading runs the configured files; a reload that installs nothing
    # puts the import state back, so the running declarations' modules
    # keep their names (Server.config.declaration_imports).
    with reload_lock, declaration_imports() as keep:
        changes = []
        configured = None
        try:
            reads = ManagerReads(manager, published_only=True)
            transforms = load(config, reads, "transforms", (Transform, CanonicalTransform), config_file=config_file)
            actor_entries = load(config, reads, "actors", (Actor,), config_file=config_file)
            configured = transforms + actor_entries
            _duplicates(configured)
            directory = Path(config.get("__config_dir", Path.cwd()))
            identities = {}
            for entry in actor_entries:
                # The identity captures the actor's file; check each one here,
                # so its error names the actor, before reconcile compares them.
                try:
                    identities[entry.name] = entry.item.identity()
                except Exception as error:
                    raise DeploymentError(
                        f"actor {entry.name!r}: {error}", code="invalid_declaration",
                        declaration=describe("actor", entry.spec, directory, config_file, error, name=entry.name),
                    ) from error
            items = [entry.item for entry in actor_entries]
            planned = actors.reconcile(items, dry_run=True, identities=identities)
            outputs = [
                {"source_id": actor.source_id, "stream_name": port, "value_kind": spec.value_kind,
                 **({"unit": spec.unit} if spec.unit else {}),
                 **({"quantity_kind": spec.quantity_kind} if spec.quantity_kind else {})}
                for actor in items for port, spec in type(actor).outputs.items()
            ]
            locations = {entry.name: entry.location for entry in transforms}
            # Adopts a published plan first, so a pending install's
            # locations count once they are accepted.
            found = conflicts(configured, manager.transforms.locations(), actors.locations())
            if found and not dry_run and not allow_replacement:
                raise DeploymentError(
                    _conflict_message(found), code="declaration_conflict", conflicts=found,
                    declaration=None,
                )
            if found and not dry_run:
                log.warning("%s; replacing them as acknowledged", _conflict_message(found).split("\n")[0])
                for item in found:
                    log.warning("  %s %s: installed %s, now %s", item["kind"], item["name"],
                                item["installed"] or "(not recorded)", item["proposed"])
            # Prevent snapshot catch-up from reinstalling the former plan
            # between registration and compilation. Child setup calls the
            # server and must run after releasing the configuration lock.
            with manager.transforms.configuration:
                try:
                    staged = None
                    # Preview bindings need the new streams before they exist.
                    if outputs and dry_run:
                        staged = manager.preview_actor_outputs(outputs)
                    elif outputs and manager.register_actor_outputs(outputs)["changed"]:
                        changes.append("registered the configured actors' output streams")
                except ValueError as error:
                    raise DeploymentError(str(error), code="invalid_declaration") from error
                try:
                    result = _guarded(
                        manager.apply_transforms, [entry.item for entry in transforms],
                        configured=transforms, directory=directory, config_file=config_file,
                        changes=changes, locations=locations, dry_run=dry_run, staged=staged, background=True,
                    )
                except DeploymentError:
                    if changes:
                        manager.transforms.reconcile()
                    raise
                if dry_run:
                    return {"transforms": result, "actors": planned, "conflicts": found}
                keep()
            # Actors may read the new outputs. A retry starts them after publication.
            if "receipt" in result:
                return {"transforms": result, "actors": {"pending": True}, "conflicts": found}
            changes.append("installed the configured transforms")
            reconciled = actors.reconcile(items, identities=identities,
                                          locations={entry.name: entry.location for entry in actor_entries})
            manager.deletions.install_actor_outputs(outputs, reconciled.get("failed", {}))
            return {"transforms": result, "actors": reconciled, "conflicts": found}
        except DeploymentError as error:
            error.deployment = state(manager, actors, configured)
            raise
        except Exception as error:
            failure = DeploymentError(f"{type(error).__name__}: {error}", code="deployment_failed",
                                      stage="failed", changes=changes)
            failure.deployment = state(manager, actors, configured)
            raise failure from error


def _guarded(apply, items, *, configured, directory, config_file, changes=(), **options):
    """Run ``apply`` on the transforms, turning a declaration's compile error into
    a ``DeploymentError`` naming its configuration entry.

    A ``ValueError`` from ``Transforms.apply`` is raised before the plan is
    submitted, so it changed no transform; ``changes`` lists what this
    reload had already changed, which decides the stage.
    """
    from acquirium.transforms import DeclarationError

    try:
        return apply(items, **options)
    except ValueError as error:
        name = getattr(error, "transform", None) if isinstance(error, DeclarationError) else None
        entry = next((entry for entry in configured if entry.name == name), None)
        declaration = None
        if entry is not None:
            declaration = describe("transform", entry.spec, directory, config_file, error, name=name)
        raise DeploymentError(
            str(error), code="invalid_declaration", stage="failed" if changes else "rejected",
            declaration=declaration, changes=changes,
        ) from error


def _conflict_message(found) -> str:
    """One line per conflict, as the logs and Python exceptions show them."""
    lines = [f"{len(found)} declaration conflict{'s' if len(found) != 1 else ''}: "
             "installed names would be replaced from another location"]
    lines += [f"  {item['kind']} {item['name']}: installed {item['installed'] or '(not recorded)'}, "
              f"proposed {item['proposed']}" for item in found]
    lines.append("Rename the declarations, restore their locations, or reload with --allow-replacement")
    return "\n".join(lines)

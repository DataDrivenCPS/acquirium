"""Load Acquirium configuration and resolve its server-side resources.

The CLI sets ``ACQUIRIUM_CONFIG`` to the absolute path of the toml file
when it starts uvicorn. An empty value explicitly means no config, which
lets ``aq.init(data_dir=...)`` ignore an unrelated file in its working
directory without manufacturing an empty config file.

Config shape::

    [ontologies]
    sources = [
        # Plain string: load as-is; the file's declared owl:Ontology IRI
        # becomes the IRI in ontoenv.
        "./local-extensions.ttl",
        # Table form: load the source and rewrite its declared ontology
        # IRI to ``as`` before adding (always with overwrite=True, so it
        # replaces any pre-existing graph at that IRI).
        { source = "https://qudt.org/3.3.0/vocab/unit",
          as = "https://qudt.org/vocab/unit" },
    ]

Relative file paths are resolved against the directory containing the
toml file. URLs and ``urn:`` IRIs are passed through unchanged.
"""

from __future__ import annotations

import importlib
import importlib.machinery
import importlib.util
import logging
from collections.abc import MutableMapping
from contextlib import contextmanager
from hashlib import sha256
import json
import os
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from acquirium.Storage.ledger import is_postgres

_logger = logging.getLogger("acquirium.config")


def split_spec(spec: str, *, base_dir: Path | None = None) -> tuple[str, str, Path | None]:
    """Split a ``module_or_file:target`` spec into ``(module part, target, file)``.

    ``file`` is the absolute, symlink-resolved path when the spec names a
    file, and None for a module. A spec names a file when its module part
    contains a slash, ends in ``.py`` or exists relative to the working
    directory. A relative file resolves against ``base_dir``, or the
    working directory: server entries resolve against their config
    directory, CLI file specs against the caller's working directory.
    ``load_target`` and ``declaration_location`` share this rule, so a
    location always names the file that was loaded.
    """
    if ":" not in spec:
        raise ValueError(f"spec must be module_or_file:target, got {spec!r}")
    module_part, target_name = spec.rsplit(":", 1)
    file_path = Path(module_part)
    if not ("/" in module_part or file_path.suffix == ".py" or file_path.exists()):
        return module_part, target_name, None
    if not file_path.is_absolute():
        file_path = (base_dir or Path.cwd()) / file_path
    return module_part, target_name, file_path.resolve()


def declaration_location(spec: str, *, base_dir: Path) -> str:
    """The canonical ``file.py:target`` text naming where a configured
    declaration comes from, as deployment records it.

    Equivalent spellings of one file give one location: ``./a/b.py``,
    ``a//b.py``, an absolute path and a path through a symlink all resolve
    to the same file. A file inside ``base_dir``, the configuration's
    directory, is written relative to it with forward slashes, so moving
    the whole deployment directory keeps every location; a file outside it
    keeps its absolute path. A module spec keeps its dotted name. The
    location identifies the configuration entry, not the calculation: it
    plays no part in a transform's fingerprint (``acquirium.fingerprint``).
    """
    module_part, target_name, file_path = split_spec(spec, base_dir=base_dir)
    if file_path is None:
        return f"{module_part}:{target_name}"
    try:
        shown = file_path.relative_to(Path(base_dir).resolve()).as_posix()
    except ValueError:
        shown = file_path.as_posix()
    return f"{shown}:{target_name}"


# Declaration files and the modules beside them.
#
# A file spec runs as a top-level module named by its stem, from a directory
# appended to ``sys.path``, so its sibling imports work and it never shadows
# an installed module. A process has one module of each name, so two
# configured files with one stem, ``fletcher/cleaning.py`` and
# ``mete/cleaning.py``, take turns at the name ``cleaning``: the file loaded
# last is the one ``import cleaning`` and ``sys.modules`` give. Nothing
# installed depends on that name afterwards. A transform's code reaches its
# workers as the captured files themselves (``acquirium.capture``), and a
# loaded declaration's functions keep the module they were defined in.
#
# ``_DIRECTORIES`` holds the directory of every declaration file loaded: a
# module from one of them is declaration code, which another declaration
# file may take the name of; any other module with the name is installed
# code, which it may not.
_DIRECTORIES: set[Path] = set()


def _declared(module) -> bool:
    """Whether ``module``, a module or a spec, comes from a file in a
    declaration directory rather than from an installed package."""
    if isinstance(module, importlib.machinery.ModuleSpec):
        origin = module.origin if module.has_location else None
    else:
        origin = getattr(module, "__file__", None)
    return isinstance(origin, str) and Path(origin).resolve().parent in _DIRECTORIES


def load_target(spec: str, *, base_dir: Path | None = None, reload_modules: bool = True) -> object:
    """Load a configured target from a ``module_or_file:target`` spec.

    Transforms, drivers and WaterTAP model functions are all loaded here.
    A relative file resolves against ``base_dir``, or the working directory.

    A file spec imports by its stem and runs the file again on every call,
    so a reload sees it as it is now. The stem may be one another
    declaration file used, which this file then takes over, but not an
    installed module's, which it would shadow. While the file runs, the
    modules beside it are the ones its imports get (``_beside``). A module
    spec that is already imported runs again too, unless ``reload_modules``
    is false: drivers name built-in modules whose classes must stay the same
    objects. The modules a target imports in turn are not reloaded.
    """
    module_part, target_name, file_path = split_spec(spec, base_dir=base_dir)
    if file_path is not None:
        if not file_path.is_file():
            raise ValueError(f"file not found: {module_part}")
        module_name = file_path.stem
        if not module_name.isidentifier():
            raise ValueError(f"file name must be a Python module name: {file_path.name}")
        # A file stem must identify this file or another declaration file,
        # never an installed module this file would shadow.
        importlib.invalidate_caches()
        try:
            found = importlib.util.find_spec(module_name)
        except (ImportError, ValueError):
            found = False
        origin = getattr(found, "origin", None)
        if (found is not None and (origin is None or Path(origin).resolve() != file_path)
                and not (found and _declared(found))):
            raise ValueError(f"file {file_path} would import as {module_name!r}, which is already "
                             f"{origin or 'another module'}; rename the file or install it as a package")
        _DIRECTORIES.add(file_path.parent)
        module_dir = str(file_path.parent)
        if module_dir not in sys.path:
            # Appended, so transform directories never shadow installed modules.
            sys.path.append(module_dir)
        module = _run_file(module_name, file_path)
    else:
        module = sys.modules.get(module_part)
        try:
            if module is None:
                module = importlib.import_module(module_part)
            elif reload_modules:
                module = importlib.reload(module)
        except ModuleNotFoundError as error:
            raise ValueError(f"could not import module {module_part!r}: {error}") from error
    try:
        return getattr(module, target_name)
    except AttributeError as error:
        raise ValueError(f"{target_name!r} was not found in {module.__name__!r}") from error


def _run_file(name, path):
    """Run ``path`` from its current source as module ``name``.

    The source is compiled directly rather than through cached bytecode,
    whose timestamp check can miss an edit made within the same second.
    """
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    previous = sys.modules.get(name)
    sys.modules[name] = module
    try:
        with _beside(path.parent):
            exec(compile(path.read_bytes(), str(path), "exec"), module.__dict__)
    except BaseException:
        if previous is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = previous
        raise
    return module


class _Beside:
    """A finder for the modules beside a declaration file while it runs:
    each top-level name in ``names`` is found in ``directory``, unless an
    installed module has it."""

    def __init__(self, directory, names):
        self.directory, self.names = str(directory), names

    def find_spec(self, fullname, path=None, target=None):
        if path is not None or fullname not in self.names:
            return None
        elsewhere = importlib.machinery.PathFinder.find_spec(fullname)
        if elsewhere is not None and not _declared(elsewhere):
            return None
        return importlib.machinery.PathFinder.find_spec(fullname, [self.directory])


@contextmanager
def _beside(directory):
    """While a declaration file runs, its imports of the modules beside it
    get those modules, as its workers' captured bundle does, and not
    same-named modules beside another declaration file.

    Such a module already imported is set aside for the run, so the import
    finds this directory's; if the run imports this directory's, it takes
    the name, as the file takes its stem, and otherwise the one set aside
    comes back. Installed modules are never displaced.
    """
    names = {child.stem if child.suffix == ".py" else child.name for child in directory.iterdir()
             if (child.suffix == ".py" and child.stem.isidentifier())
             or (child.is_dir() and (child / "__init__.py").is_file() and child.name.isidentifier())}
    aside = {}
    for name in names:
        module = sys.modules.get(name)
        if module is not None and _declared(module) and Path(module.__file__).resolve().parent != directory:
            aside[name] = sys.modules.pop(name)
    finder = _Beside(directory, names)
    sys.meta_path.insert(0, finder)
    try:
        yield
    finally:
        sys.meta_path.remove(finder)
        for name, module in aside.items():
            sys.modules.setdefault(name, module)


@contextmanager
def declaration_imports():
    """Undo, on exit, what loading declarations did to the import state,
    unless ``keep()`` was called: a reload that installs nothing, such as
    a dry run or one refused for a conflict, leaves the running
    declarations' modules as the names ``sys.modules`` gives.

    Yields ``keep``. Restores the ``sys.modules`` entries that a
    declaration module took or added, drops the declaration directories
    appended to ``sys.path`` and forgets those first seen. Modules of installed packages
    imported meanwhile stay: they are the same whoever imports them.
    """
    modules, path, directories = dict(sys.modules), list(sys.path), set(_DIRECTORIES)
    kept = []
    try:
        yield lambda: kept.append(True)
    finally:
        if not kept:
            for name, module in list(sys.modules.items()):
                before = modules.get(name)
                if module is before or not (_declared(module) or (before is not None and _declared(before))):
                    continue
                if before is None:
                    sys.modules.pop(name, None)
                else:
                    sys.modules[name] = before
            for name, module in modules.items():
                if name not in sys.modules and _declared(module):
                    sys.modules[name] = module
            added = {str(directory) for directory in _DIRECTORIES - directories}
            sys.path[:] = [entry for entry in sys.path if entry in path or entry not in added]
            _DIRECTORIES.intersection_update(directories)


_SERVER_ENV_MAP: dict[str, str] = {
    "data_dir": "ACQUIRIUM_DATA_DIR",
    "engine_path": "ACQUIRIUM_ENGINE_PATH",
    "experiments_path": "ACQUIRIUM_EXPERIMENTS_PATH",
    "live_workers": "ACQUIRIUM_LIVE_WORKERS",
    "build_workers": "ACQUIRIUM_BUILD_WORKERS",
    "max_pending_requests": "ACQUIRIUM_MAX_PENDING_REQUESTS",
    "duckdb_memory_limit": "ACQUIRIUM_DUCKDB_MEMORY_LIMIT",
    "drain_timeout": "ACQUIRIUM_DRAIN_TIMEOUT",
    "graph_path": "ACQUIRIUM_GRAPH_PATH",
    "embedding_model": "ACQUIRIUM_EMBEDDING_MODEL",
    "exact_only": "ACQUIRIUM_EXACT_ONLY",
    "recreate": "ACQUIRIUM_RECREATE",
    "workers": "ACQUIRIUM_WORKERS",
}


# Server keys and environment variables removed without an alias, each with
# the name that replaced it. A configuration that still sets one is refused
# rather than ignored, so a resource limit never silently stops applying.
_REMOVED_SERVER_SETTINGS: dict[str, tuple[str, str]] = {
    "engine_workers": ("ACQUIRIUM_ENGINE_WORKERS", "live_workers"),
    "memory_limit": ("ACQUIRIUM_MEMORY_LIMIT", "duckdb_memory_limit"),
}


def check_removed_settings(server: dict[str, Any], environ: MutableMapping[str, str] | None = None) -> None:
    """Refuse ``[server]`` keys and environment variables that were renamed.

    ``engine_workers`` became ``live_workers`` and ``memory_limit`` became
    ``duckdb_memory_limit``, with their environment variables, and the old
    names have no alias. Raises ``ValueError`` naming the replacement.
    """
    env = os.environ if environ is None else environ
    for key in ("partition_interval", "stream_groups", "seal_after", "change_log_rows",
                "settlement_rows", "evaluation_row_budget", "epoch_requests"):
        variable = f"ACQUIRIUM_{key.upper()}"
        if key in server or variable in env:
            hint = ""
            if key == "partition_interval":
                hint = " For a nondefault width, copy readings from the previous server into a fresh store."
            raise ValueError(f"Remove {key} and {variable}. Escapement manages this automatically.{hint}")
    if "actor_state_max_bytes" in server or "ACQUIRIUM_ACTOR_STATE_MAX_BYTES" in env:
        raise ValueError("Remove actor_state_max_bytes and ACQUIRIUM_ACTOR_STATE_MAX_BYTES. "
                         "Encoded actor checkpoints have a fixed 64 MiB limit.")
    for key in ("retention", "history_epochs"):
        variable = f"ACQUIRIUM_{key.upper()}"
        if key in server or variable in env:
            raise ValueError(f"Remove {key} and {variable}. Escapement manages old versions automatically.")
    if "engine_schema" in server or "ACQUIRIUM_ENGINE_SCHEMA" in env:
        raise ValueError("Remove engine_schema and ACQUIRIUM_ENGINE_SCHEMA. Only the experiment ledger supports PostgreSQL.")
    for key, (variable, replacement) in _REMOVED_SERVER_SETTINGS.items():
        if key in server:
            raise ValueError(f"[server] {key} was renamed: use {replacement}")
        if variable in env:
            raise ValueError(
                f"{variable} was renamed: use ACQUIRIUM_{replacement.upper()}"
            )


def positive_setting(name: str, raw: str | None) -> int | None:
    """Parse an optional positive integer setting from its environment text.

    ``None`` means the setting was not given. Anything that is not a whole
    number of at least one, including booleans, raises ``ValueError``
    naming the setting.
    """
    if raw is None:
        return None
    text = raw.strip()
    if not text.isdigit() or int(text) < 1:
        raise ValueError(f"{name} must be a positive integer, got {raw!r}")
    return int(text)


def check_storage_paths(base: Path, engine_path: str | Path | None) -> None:
    """Refuse a legacy store before creating runtime files or clearing any state."""
    for name in ("timeseries.duckdb", "escapement-epoch.duckdb"):
        for legacy in (base / name, base / f"{name}.wal"):
            if legacy.exists() or legacy.is_symlink():
                raise ValueError(
                    f"Legacy Acquirium storage at {legacy}. Preserve the original and "
                    "choose a fresh data directory."
                )
    if engine_path is not None:
        if is_postgres(engine_path):
            raise ValueError("This Escapement build requires a directory, not a PostgreSQL URL")
        path = Path(engine_path)
        if path.is_file() or path.name == "escapement-epoch.duckdb":
            raise ValueError(f"engine_path must be a directory. Choose a fresh directory instead of {path}.")


# The managed runtime is deliberately private, persistent, and dependency-free.
# Keep this profile separate from the public ``acquirium server`` defaults,
# which listen on a stable port and may bind beyond loopback.
DEFAULT_LOCAL_CONFIG: dict[str, Any] = {
    "server": {
        "enabled": True,
        "data_dir": ".acquirium",
        "host": "127.0.0.1",
        "port": 0,
        "workers": 1,
        "recreate": False,
        "exact_only": True,
    }
}


@dataclass(frozen=True)
class LoadedConfig:
    """One resolved config shared by the CLI, runtime, and server."""

    data: dict[str, Any]
    path: Path | None
    directory: Path
    fingerprint: str | None

    def activate(self) -> None:
        """Tell server processes exactly which config was selected."""
        os.environ["ACQUIRIUM_CONFIG"] = str(self.path) if self.path else ""

    def apply_server_env(
        self, environ: MutableMapping[str, str] | None = None
    ) -> None:
        """Apply ``[server]`` values without overriding explicit environment."""
        target = os.environ if environ is None else environ
        server = self.data.get("server", {})
        for key, env_var in _SERVER_ENV_MAP.items():
            if key not in server:
                continue
            value = server[key]
            # A PostgreSQL URL names a database, not a file.
            if key in {"data_dir", "engine_path", "experiments_path", "graph_path"} and not is_postgres(value):
                path = Path(value)
                value = (
                    str((self.directory / path).resolve())
                    if not path.is_absolute()
                    else str(path)
                )
            if isinstance(value, list):
                encoded = ",".join(str(item) for item in value)
            elif isinstance(value, bool):
                encoded = "true" if value else "false"
            else:
                encoded = str(value)
            target.setdefault(env_var, encoded)


def load_config(path: Path | None = None, *, discover: bool = True) -> LoadedConfig:
    """Load one config, optionally discovering ``./acquirium.toml``."""
    selected = path
    if selected is None and discover:
        default = Path("acquirium.toml")
        selected = default if default.is_file() else None
    if selected is not None:
        selected = selected.expanduser().resolve()
        with selected.open("rb") as config_file:
            data = tomllib.load(config_file)
        if "read_batch_size" in data.get("server", {}):
            raise ValueError("Remove [server] read_batch_size. Acquirium batches Arrow responses automatically.")
        directory = selected.parent
        # Resolve driver paths relative to the selected configuration file.
        data["__config_dir"] = str(directory)
        fingerprint = sha256(
            json.dumps(data, sort_keys=True, default=str).encode()
        ).hexdigest()
    else:
        data = {}
        directory = Path.cwd().resolve()
        fingerprint = None
    return LoadedConfig(data, selected, directory, fingerprint)


def load_local_config(
    path: Path | None = None, *, discover: bool = True
) -> LoadedConfig:
    """Load configuration over the managed runtime's explicit defaults."""
    loaded = load_config(path, discover=discover)
    data = dict(loaded.data)
    data["server"] = {
        **DEFAULT_LOCAL_CONFIG["server"],
        **loaded.data.get("server", {}),
    }
    return LoadedConfig(
        data=data,
        path=loaded.path,
        directory=loaded.directory,
        fingerprint=loaded.fingerprint,
    )


def load_active_config() -> LoadedConfig:
    """Load the config explicitly selected by the launcher.

    If the launcher has not selected one, retain the historical cwd lookup.
    Presence of an empty ``ACQUIRIUM_CONFIG`` suppresses that lookup.
    """
    if "ACQUIRIUM_CONFIG" not in os.environ:
        return load_config()
    value = os.environ["ACQUIRIUM_CONFIG"]
    return (
        load_config(Path(value), discover=False)
        if value
        else load_config(discover=False)
    )


@dataclass(frozen=True)
class OntologySource:
    """One entry from ``[ontologies] sources``.

    - ``source`` is a URL or absolute file path (relative paths get
      resolved against the toml file's directory at load time).
    - ``rename_to`` is the canonical IRI to rewrite the loaded graph's
      declared ``owl:Ontology`` to; ``None`` means "use the IRI declared
      in the source file."
    """
    source: str
    rename_to: str | None = None


@dataclass(frozen=True)
class OntologyConfig:
    sources: tuple[OntologySource, ...] = ()


def _resolve_source(src: str, base_dir: Path) -> str:
    """URLs and urn: stay as-is; relative file paths resolve against base_dir."""
    if "://" in src or src.startswith("urn:"):
        return src
    p = Path(src)
    if not p.is_absolute():
        p = (base_dir / p).resolve()
    return str(p)


def _parse_entry(entry: object, base_dir: Path) -> OntologySource | None:
    if isinstance(entry, str):
        return OntologySource(source=_resolve_source(entry, base_dir))
    if isinstance(entry, dict):
        d: dict = entry  # narrow `dict[Never, Never]` away for the type checker
        src = d.get("source")
        if not isinstance(src, str):
            _logger.warning("ontologies.sources entry missing 'source' string: %r", entry)
            return None
        rename = d.get("as")
        if rename is not None and not isinstance(rename, str):
            _logger.warning(
                "ontologies.sources entry has non-string 'as': %r (ignored)", entry
            )
            rename = None
        return OntologySource(
            source=_resolve_source(src, base_dir),
            rename_to=rename,
        )
    _logger.warning("ontologies.sources: ignoring unrecognized entry %r", entry)
    return None


def load_ontology_config(loaded: LoadedConfig | None = None) -> OntologyConfig:
    """Read ontology settings from the acquirium.toml pointed to by
    ``ACQUIRIUM_CONFIG`` (set by the CLI). Returns an empty config when
    no file is reachable — bundled ontology defaults still load."""
    try:
        if loaded is None:
            loaded = load_active_config()
    except Exception as exc:
        _logger.warning("failed to load Acquirium config: %s", exc)
        return OntologyConfig()

    raw_sources = loaded.data.get("ontologies", {}).get("sources", [])
    parsed = (
        source
        for source in (_parse_entry(entry, loaded.directory) for entry in raw_sources)
        if source is not None
    )
    return OntologyConfig(sources=tuple(parsed))

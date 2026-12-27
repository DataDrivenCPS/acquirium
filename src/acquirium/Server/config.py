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
import importlib.util
import logging
from collections.abc import MutableMapping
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


def load_target(spec: str, *, base_dir: Path | None = None, reload_modules: bool = True) -> object:
    """Load a configured target from a ``module_or_file:target`` spec.

    Transforms, drivers and WaterTAP model functions are all loaded here.
    A relative file resolves against ``base_dir``, or the working directory.

    A file spec imports by its stem, without shadowing an installed module
    or reusing a same-named file from another directory, and runs the file
    again on every call, so a reload sees it as it is now. A module spec
    that is already imported runs again too, unless ``reload_modules`` is
    false: drivers name built-in modules whose classes must stay the same
    objects. The modules a target imports in turn are not reloaded.
    """
    if ":" not in spec:
        raise ValueError(f"spec must be module_or_file:target, got {spec!r}")
    module_part, target_name = spec.rsplit(":", 1)
    file_path = Path(module_part)
    is_file = "/" in module_part or file_path.suffix == ".py" or file_path.exists()
    if is_file:
        # Server entries resolve against their config directory; CLI file
        # specs use the caller's working directory when no base is supplied.
        if not file_path.is_absolute():
            file_path = ((base_dir or Path.cwd()) / file_path).resolve()
        if not file_path.is_file():
            raise ValueError(f"file not found: {module_part}")
        module_name = file_path.stem
        if not module_name.isidentifier():
            raise ValueError(f"file name must be a Python module name: {file_path.name}")
        # A file stem must identify this file, without shadowing installed
        # modules or reusing a same-named file from another directory.
        importlib.invalidate_caches()
        try:
            found = importlib.util.find_spec(module_name)
        except (ImportError, ValueError):
            found = False
        origin = getattr(found, "origin", None)
        if found is not None and (origin is None or Path(origin).resolve() != file_path):
            raise ValueError(f"file {file_path} would import as {module_name!r}, which is already "
                             f"{origin or 'another module'}; rename the file or install it as a package")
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
        exec(compile(path.read_bytes(), str(path), "exec"), module.__dict__)
    except BaseException:
        if previous is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = previous
        raise
    return module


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

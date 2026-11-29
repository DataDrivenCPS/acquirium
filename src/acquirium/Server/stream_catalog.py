"""Durable stream catalogs referenced by Escapement's published epochs."""

from __future__ import annotations

import json
from functools import lru_cache
from hashlib import sha256
from pathlib import Path

from acquirium.internals.atomic_file import sync_directory, write_atomic


_EMPTY_CATALOG = {key: {} for key in ("points", "kinds", "raw_units", "current", "raw", "units")}


class StreamCatalogs:
    """Store each canonical catalog once, before its publication is admitted."""

    def __init__(self, directory: Path):
        self.directory = directory / "stream-catalogs"

    def create_directory(self) -> None:
        """Create the catalog directory before writing durable state inside it."""
        try:
            self.directory.mkdir()
        except FileExistsError:
            pass
        else:
            sync_directory(self.directory.parent)

    def stage(self, catalog: dict) -> str:
        """Return the revision after its contents and directory entry are durable."""
        data = json.dumps(catalog, sort_keys=True, separators=(",", ":")).encode()
        revision = sha256(data).hexdigest()
        self.create_directory()
        path = self.directory / f"{revision}.json"
        if not path.exists():
            write_atomic(path, data)
        return revision

    @lru_cache(maxsize=8)
    def load(self, revision: str) -> dict:
        """Read a published revision and fail on missing or altered metadata."""
        if len(revision) != 64 or any(char not in "0123456789abcdef" for char in revision):
            raise RuntimeError("invalid stream catalog revision")
        data = (self.directory / f"{revision}.json").read_bytes()
        if sha256(data).hexdigest() != revision:
            raise RuntimeError(f"stream catalog {revision} has changed")
        return json.loads(data)

    def at(self, snapshot) -> dict:
        """Load the snapshot's catalog or use empty metadata before the first publication."""
        revision = snapshot.catalog_revision
        return _EMPTY_CATALOG if revision is None else self.load(revision)

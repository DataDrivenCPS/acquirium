"""Durable stream catalogs referenced by Escapement's published epochs."""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

from acquirium.internals.atomic_file import ContentStore, canonical_json


_EMPTY_CATALOG = {key: {} for key in ("points", "kinds", "raw_units", "canonical", "raw", "units")}


class StreamCatalogs:
    """Store each canonical catalog once, before its publication is admitted."""

    def __init__(self, directory: Path):
        self._files = ContentStore(directory / "stream-catalogs", ".json")

    def stage(self, catalog: dict) -> str:
        """Return the revision after its contents and directory entry are durable."""
        return self._files.put(canonical_json(catalog).encode())

    @lru_cache(maxsize=8)
    def load(self, revision: str) -> dict:
        """Read a published revision and fail on missing or altered metadata."""
        data = self._files.get(revision)
        if data is None:
            raise RuntimeError(f"stream catalog {revision} is missing")
        return json.loads(data)

    def at(self, snapshot) -> dict:
        """Load the snapshot's catalog or use empty metadata before the first publication."""
        revision = snapshot.catalog_revision
        return _EMPTY_CATALOG if revision is None else self.load(revision)

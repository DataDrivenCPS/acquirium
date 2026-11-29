"""Durable stream catalogs referenced by Escapement's published epochs."""

from __future__ import annotations

import json
import os
from functools import lru_cache
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile


class StreamCatalogs:
    """Store each canonical catalog once, before its publication is admitted."""

    def __init__(self, directory: Path):
        self.directory = directory / "stream-catalogs"

    def stage(self, catalog: dict) -> str:
        """Return the revision after its contents and directory entry are durable."""
        data = json.dumps(catalog, sort_keys=True, separators=(",", ":")).encode()
        revision = sha256(data).hexdigest()
        try:
            self.directory.mkdir()
        except FileExistsError:
            pass
        else:
            self._sync_directory(self.directory.parent)
        path = self.directory / f"{revision}.json"
        if not path.exists():
            temporary = None
            try:
                with NamedTemporaryFile(dir=self.directory, delete=False) as handle:
                    temporary = Path(handle.name)
                    handle.write(data)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(temporary, path)
            finally:
                if temporary is not None:
                    temporary.unlink(missing_ok=True)
            self._sync_directory(self.directory)
        return revision

    @staticmethod
    def _sync_directory(path):
        """Persist the directory entries before publishing references to them."""
        directory = os.open(path, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    @lru_cache(maxsize=8)
    def load(self, revision: str) -> dict:
        """Read a published revision and fail on missing or altered metadata."""
        if len(revision) != 64 or any(char not in "0123456789abcdef" for char in revision):
            raise RuntimeError("invalid stream catalog revision")
        data = (self.directory / f"{revision}.json").read_bytes()
        if sha256(data).hexdigest() != revision:
            raise RuntimeError(f"stream catalog {revision} has changed")
        return json.loads(data)

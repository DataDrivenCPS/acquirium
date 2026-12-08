"""Publish file contents before a durable store begins referring to them.

``write_atomic`` replaces one file so readers see either the old or the new
bytes. ``ContentStore`` builds on it for immutable files named by the SHA-256
of their bytes: the app module cache and the stream catalogs that published
epochs refer to. Each write is durable, directory entry included, before the
caller hands the name to Escapement.
"""

import json
import os
import re
import sys
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile


def sync_directory(path: Path) -> None:
    """Flush directory entries on platforms that support a directory fd."""
    if sys.platform == "win32":
        return  # The Windows writer uses a write-through rename instead.
    directory = os.open(path, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def ensure_directory(path: Path) -> None:
    """Create ``path`` if it is missing and make its parent's entry for it durable."""
    try:
        path.mkdir()
    except FileExistsError:
        return
    sync_directory(path.parent)


def canonical_json(value) -> str:
    """Encode ``value`` with sorted keys and no spaces, so equal values hash alike."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def is_sha256(digest) -> bool:
    """Whether ``digest`` is a lowercase hexadecimal SHA-256 digest."""
    return isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest) is not None


def _replace_windows(source: Path, path: Path) -> None:
    """Replace a file with a write-through rename using Windows wide paths."""
    import ctypes
    from ctypes import wintypes

    move = ctypes.WinDLL("kernel32", use_last_error=True).MoveFileExW
    move.argtypes = (wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD)
    move.restype = wintypes.BOOL
    replace_existing, write_through = 0x1, 0x8
    if not move(str(source), str(path), replace_existing | write_through):
        raise ctypes.WinError(ctypes.get_last_error())


def write_atomic(path: Path, data: bytes) -> None:
    """Flush a file and publish it by replacement within its parent directory."""
    temporary = None
    try:
        with NamedTemporaryFile(dir=path.parent, delete=False) as handle:
            temporary = Path(handle.name)
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        if sys.platform == "win32":
            _replace_windows(temporary, path)
        else:
            os.replace(temporary, path)
            sync_directory(path.parent)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


class ContentStore:
    """Immutable files in one directory, each named by its bytes' SHA-256 digest."""

    def __init__(self, directory: Path, suffix: str):
        self.directory, self.suffix = directory, suffix

    def path(self, digest: str) -> Path:
        return self.directory / f"{digest}{self.suffix}"

    def put(self, data: bytes) -> str:
        """Store ``data`` and return its digest once the file is durable.

        An existing file with other bytes, from an interrupted or corrupted
        earlier write, is replaced.
        """
        digest = sha256(data).hexdigest()
        ensure_directory(self.directory)
        path = self.path(digest)
        if not path.exists() or path.read_bytes() != data:
            write_atomic(path, data)
        return digest

    def get(self, digest: str) -> bytes | None:
        """The stored bytes, or None when no file has this digest.

        Raises ValueError for a malformed digest or for contents that no
        longer match it.
        """
        if not is_sha256(digest):
            raise ValueError(f"invalid content digest {digest!r}")
        try:
            data = self.path(digest).read_bytes()
        except FileNotFoundError:
            return None
        if sha256(data).hexdigest() != digest:
            raise ValueError(f"stored content {digest} no longer matches its digest")
        return data

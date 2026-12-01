"""Durable atomic file writes and canonical hashing helpers.

``write_atomic`` replaces one file so readers see either the old or the new
bytes, flushing both file contents and the parent directory entry.
"""

import json
import os
import re
import sys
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

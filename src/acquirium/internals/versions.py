"""Installed package versions and the Python environment, for diagnostics.

Versions come from installed package metadata only: a distinct
candidate needs a distinct package version to be told apart. Nothing here
inspects a Git checkout or reaches the network, so ``acquirium --version``
works offline.
"""

from __future__ import annotations

from importlib import metadata
import platform

def package_version(name: str) -> str | None:
    """The installed version of distribution ``name``, or None if it is not installed."""
    try:
        return metadata.version(name)
    except metadata.PackageNotFoundError:
        return None


def environment() -> dict:
    """Identify the local runtime without contacting a server."""
    return {
        "acquirium": package_version("acquirium"),
        "escapement": package_version("escapement-db"),
        "python": platform.python_version(),
        "implementation": platform.python_implementation(),
        "os": f"{platform.system()} {platform.release()}".strip(),
        "machine": platform.machine(),
    }

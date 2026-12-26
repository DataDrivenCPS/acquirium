"""Installed package versions and the Python environment, for diagnostics.

Versions come from installed package metadata only: a distinct
candidate needs a distinct package version to be told apart. Nothing here
inspects a Git checkout or reaches the network, so ``acquirium --version``
works offline.
"""

from __future__ import annotations

from importlib import metadata
import platform

#: The response header carrying the server's Acquirium version.
VERSION_HEADER = "X-Acquirium-Version"


def package_version(name: str) -> str | None:
    """The installed version of distribution ``name``, or None if it is not installed."""
    try:
        return metadata.version(name)
    except metadata.PackageNotFoundError:
        return None


def acquirium_version() -> str | None:
    return package_version("acquirium")


def environment() -> dict:
    """This process's Python and operating system, as diagnostics report them."""
    return {
        "python": platform.python_version(),
        "implementation": platform.python_implementation(),
        "os": f"{platform.system()} {platform.release()}".strip(),
        "machine": platform.machine(),
    }

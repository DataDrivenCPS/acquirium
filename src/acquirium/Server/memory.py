"""The memory DuckDB may use when no limit is configured."""

import os
from pathlib import Path

import psutil

# Where Linux containers state their memory limit, cgroup v2 and then v1. Each
# holds a byte count, or for no limit "max" or a number above any host's memory.
_CONTAINER_LIMITS = (
    Path("/sys/fs/cgroup/memory.max"),
    Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
)


def total_memory() -> int:
    """The bytes of memory this process can use: the machine's, or less in a
    container that sets a limit."""
    total = psutil.virtual_memory().total
    for path in _CONTAINER_LIMITS:
        try:
            limit = int(path.read_text())
        except (OSError, ValueError):
            continue
        if 0 < limit < total:
            total = limit
    return total


def default_duckdb_memory_limit() -> int | None:
    """A quarter of the memory, as DuckDB's own default of 80% leaves too little
    for the server's other memory, the workers and the drivers. ``None`` when
    Escapement's environment variable sets a limit, which it then reads."""
    if os.environ.get("ESCAPEMENT_DUCKDB_MEMORY_LIMIT", "").strip():
        return None
    return total_memory() // 4

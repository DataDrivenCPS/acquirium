"""Window and calculation declarations used by the Acquirium app API."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
import sys

import pandas as pd

from acquirium.core import time_ns


def duration_ns(value: timedelta, name: str) -> int:
    """Convert a duration such as ``pd.Timedelta("5m")`` to nanoseconds."""
    if not isinstance(value, timedelta):
        raise TypeError(f"{name} must be a timedelta, such as pd.Timedelta(\"5m\")")
    # pd.Timedelta subclasses timedelta and adds a nanoseconds component.
    seconds = value.days * 86_400 + value.seconds
    return seconds * 1_000_000_000 + value.microseconds * 1000 + getattr(value, "nanoseconds", 0)


def duration(ns: int) -> pd.Timedelta:
    """Rebuild a stored nanosecond duration without losing precision."""
    return pd.Timedelta(ns, unit="ns")


@dataclass(frozen=True)
class Pointwise:
    def to_dict(self):
        return {"kind": "pointwise"}


@dataclass(frozen=True)
class FixedBucket:
    """Buckets of ``width``, aligned to ``origin`` (the Unix epoch by default)."""

    width: timedelta
    origin: datetime | int | str = 0

    def __post_init__(self):
        self.to_dict()

    def to_dict(self):
        return {"kind": "fixed", "width_ns": duration_ns(self.width, "width"), "origin_ns": time_ns(self.origin)}


@dataclass(frozen=True)
class Rolling:
    """A result every ``step``, reading ``lookback`` before and ``lookahead`` after it."""

    lookback: timedelta
    step: timedelta
    lookahead: timedelta = timedelta()
    origin: datetime | int | str = 0

    def __post_init__(self):
        self.to_dict()

    def to_dict(self):
        return {
            "kind": "rolling", "step_ns": duration_ns(self.step, "step"), "origin_ns": time_ns(self.origin),
            "lookback_ns": duration_ns(self.lookback, "lookback"),
            "lookahead_ns": duration_ns(self.lookahead, "lookahead"),
        }


@dataclass(frozen=True)
class PythonFunction:
    """Identify a calculation by its location, source digest, and entry point."""

    path: str
    sha256: str
    entrypoint: str
    batch: bool = False
    sequential: bool = False
    helpers: tuple[tuple[str, str, str], ...] = ()
    dependencies: tuple[str, ...] = ()

    @classmethod
    def from_file(cls, path, entrypoint, *, batch=False, sequential=False, helpers=None, dependencies=()):
        """Record the calculation and named helper sources at their current digests.

        Helpers map top-level import names to local Python files. Dependencies
        names installed distributions whose versions must match the deployment.
        """
        path = Path(path).resolve()
        captured = []
        for name, source in sorted((helpers or {}).items()):
            if not name.isidentifier() or name in sys.stdlib_module_names:
                raise ValueError(f"invalid helper module name {name!r}")
            source = Path(source).resolve()
            captured.append((name, str(source), sha256(source.read_bytes()).hexdigest()))
        if isinstance(dependencies, str):
            raise ValueError("dependencies must be a sequence of distribution names")
        dependencies = tuple(dependencies)
        if any(not isinstance(name, str) or not name for name in dependencies):
            raise ValueError("dependencies must be a sequence of distribution names")
        return cls(str(path), sha256(path.read_bytes()).hexdigest(), entrypoint, batch, sequential,
                   tuple(captured), tuple(sorted(set(dependencies))))

    def to_dict(self):
        """Build the transport spec with execution flags only when enabled."""
        spec = {"kind": "python", "path": self.path, "sha256": self.sha256, "entrypoint": self.entrypoint}
        if self.batch:
            spec["batch"] = True
        if self.sequential:
            spec["sequential"] = True
        if self.helpers:
            spec["helpers"] = [{"name": name, "path": path, "sha256": digest}
                               for name, path, digest in self.helpers]
        if self.dependencies:
            spec["dependencies"] = list(self.dependencies)
        return spec

"""Window and calculation declarations used by the Acquirium app API."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
import re
import sys

import pandas as pd

from acquirium.core import time_ns


def is_simple_name(value) -> bool:
    """Whether an app or actor name uses only letters, digits, ``_``, ``.`` and ``-``.

    Names become parts of source IDs, stream references and file names.
    """
    return isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_.-]+", value) is not None


# A duration is one or more "<integer><unit>" terms, largest unit first and
# each unit at most once, as in "1h30m". "m" is minutes; there are no months
# or years, whose length varies.
_DURATION_UNITS = {"d": 86_400_000_000_000, "h": 3_600_000_000_000, "m": 60_000_000_000,
                   "s": 1_000_000_000, "ms": 1_000_000, "us": 1000}
_DURATION_TERM = re.compile(r"(\d+)(us|ms|s|m|h|d)")


def duration_ns(value: timedelta | str, name: str) -> int:
    """Convert a duration such as ``"5m"``, ``"1h30m"`` or a timedelta to nanoseconds."""
    if isinstance(value, str):
        terms = list(_DURATION_TERM.finditer(value))
        order = [list(_DURATION_UNITS).index(term.group(2)) for term in terms]
        if not terms or "".join(term.group() for term in terms) != value or order != sorted(set(order)):
            raise ValueError(f'{name} must be a duration such as "5m" or "1h30m", not {value!r}')
        return sum(int(term.group(1)) * _DURATION_UNITS[term.group(2)] for term in terms)
    if not isinstance(value, timedelta):
        raise TypeError(f'{name} must be a duration such as "5m" or a timedelta')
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

    width: timedelta | str
    origin: datetime | int | str = 0

    def __post_init__(self):
        self.to_dict()

    def to_dict(self):
        return {"kind": "fixed", "width_ns": duration_ns(self.width, "width"), "origin_ns": time_ns(self.origin)}


@dataclass(frozen=True)
class Rolling:
    """A result every ``step``, reading ``lookback`` before and ``lookahead`` after it."""

    lookback: timedelta | str
    step: timedelta | str
    lookahead: timedelta | str = "0s"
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

    def __post_init__(self):
        if self.batch and self.sequential:
            raise ValueError("a Python function can be batch or sequential")
        if not isinstance(self.helpers, tuple) or any(
            not isinstance(helper, tuple) or len(helper) != 3
            or not all(isinstance(part, str) for part in helper)
            or not helper[0].isidentifier() or helper[0] in sys.stdlib_module_names
            for helper in self.helpers
        ):
            raise ValueError("helpers must name standalone Python module sources")
        if len({name for name, _, _ in self.helpers}) != len(self.helpers):
            raise ValueError("a helper module name must be unique")
        if not isinstance(self.dependencies, tuple) or any(
            not isinstance(name, str) or not name for name in self.dependencies
        ):
            raise ValueError("dependencies must be a sequence of distribution names")

    @classmethod
    def from_dict(cls, data):
        """Rebuild a function from its ``to_dict`` spec; other kinds are rejected."""
        if not isinstance(data, dict) or data.get("kind") != "python":
            raise ValueError("apps require a PythonFunction")
        fields = {"kind", "path", "sha256", "entrypoint", "batch", "sequential", "helpers", "dependencies"}
        if not {"path", "sha256", "entrypoint"} <= data.keys() <= fields:
            raise ValueError(f"Python function fields must be among {sorted(fields)}")
        helpers = data.get("helpers", ())
        if not isinstance(helpers, (list, tuple)) or any(
            not isinstance(helper, dict) or helper.keys() != {"name", "path", "sha256"} for helper in helpers
        ):
            raise ValueError("helpers must name standalone Python module sources")
        dependencies = data.get("dependencies", ())
        if not isinstance(dependencies, (list, tuple)):
            raise ValueError("dependencies must be a sequence of distribution names")
        return cls(
            data["path"], data["sha256"], data["entrypoint"],
            data.get("batch", False), data.get("sequential", False),
            tuple((helper["name"], helper["path"], helper["sha256"]) for helper in helpers),
            tuple(dependencies),
        )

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
        if any(not isinstance(name, str) for name in dependencies):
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

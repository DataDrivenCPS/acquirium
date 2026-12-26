"""Window and calculation declarations used by the Acquirium transform API."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
import re
import sys

from acquirium.internals.timestamps import time_ns


def is_simple_name(value) -> bool:
    """Whether a transform name uses only letters, digits, ``_``, ``.`` and ``-``.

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


def duration(ns: int) -> timedelta:
    """Rebuild a stored duration; transform durations have microsecond precision."""
    return timedelta(microseconds=ns // 1000)


@dataclass(frozen=True)
class Pointwise:
    def to_dict(self):
        return {"kind": "pointwise"}


@dataclass(frozen=True)
class FixedBucket:
    """Buckets of ``width``, aligned to ``origin`` (the Unix epoch by default).

    Scalars use the bucket start. Timestamped results may land anywhere
    within the bucket's half-open bounds.
    """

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
class WindowShape:
    """The geometry Acquirium gives Escapement for independent inputs.

    Every input drives, and every role reads the same span. Instant anchors
    have no step. Point bodies own one nanosecond, buckets own one step.
    See Escapement's docs/windows.md, "Window arithmetic".
    """

    step: int | None
    origin: int
    width: int
    before: int
    after: int

    @classmethod
    def of(cls, window):
        """Check the window before compiling a plan or selecting trial rows."""
        spec = window.to_dict()
        if any(value % 1000 for key, value in spec.items() if key.endswith("_ns")):
            raise ValueError("transform windows must have microsecond precision")
        if any(not -(2**63) <= value < 2**63 for key, value in spec.items() if key.endswith("_ns")):
            raise ValueError("transform window exceeds signed nanoseconds")
        step = spec.get("step_ns", spec.get("width_ns"))
        before, after = spec.get("lookback_ns", 0), spec.get("lookahead_ns", 0)
        if step is not None and step <= 0:
            raise ValueError("transform bucket width or rolling step must be positive")
        if before < 0 or after < 0:
            raise ValueError("transform lookback and lookahead must be nonnegative")
        return cls(step, spec.get("origin_ns", 0), spec.get("width_ns", 1), before, after)

    def align(self, start):
        """First possible anchor at or after start, even before the origin."""
        return start if self.step is None else start + (self.origin - start) % self.step


@dataclass(frozen=True)
class PythonFunction:
    """A calculation class identified by its whole file, class name, and captured imports.

    ``entrypoint`` names the class. ``helpers`` holds ``(module name, path,
    sha256)`` for each local module the file imports, directly or through
    another helper; ``dependencies`` names the installed distributions it
    imports, whose versions the worker must match. Build one with
    ``acquirium.capture.capture``; the server reads each file by path and
    refuses it if its digest changed.
    """

    path: str
    sha256: str
    entrypoint: str
    sequential: bool = False
    helpers: tuple[tuple[str, str, str], ...] = ()
    dependencies: tuple[str, ...] = ()

    def __post_init__(self):
        if not isinstance(self.helpers, tuple) or any(
            not isinstance(helper, tuple) or len(helper) != 3
            or not all(isinstance(part, str) for part in helper)
            or not all(part.isidentifier() for part in helper[0].split("."))
            or helper[0].split(".")[0] in sys.stdlib_module_names
            for helper in self.helpers
        ):
            raise ValueError("helpers must name local Python module sources")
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
            raise ValueError("transforms require a Python function")
        fields = {"kind", "path", "sha256", "entrypoint", "sequential", "helpers", "dependencies"}
        if not {"path", "sha256", "entrypoint"} <= data.keys() <= fields:
            raise ValueError(f"Python function fields must be among {sorted(fields)}")
        helpers = data.get("helpers", ())
        if not isinstance(helpers, (list, tuple)) or any(
            not isinstance(helper, dict) or helper.keys() != {"name", "path", "sha256"} for helper in helpers
        ):
            raise ValueError("helpers must name local Python module sources")
        dependencies = data.get("dependencies", ())
        if not isinstance(dependencies, (list, tuple)):
            raise ValueError("dependencies must be a sequence of distribution names")
        return cls(
            data["path"], data["sha256"], data["entrypoint"], data.get("sequential", False),
            tuple((helper["name"], helper["path"], helper["sha256"]) for helper in helpers),
            tuple(dependencies),
        )

    def identity(self):
        """The spec without file paths: what decides whether the calculation
        changed. Moving a file without changing its contents keeps it."""
        spec = self.to_dict()
        spec.pop("path")
        if self.helpers:
            spec["helpers"] = sorted((name, digest) for name, _, digest in self.helpers)
        return spec

    def to_dict(self):
        """Build the transport spec, listing optional fields only when set."""
        spec = {"kind": "python", "path": self.path, "sha256": self.sha256, "entrypoint": self.entrypoint}
        if self.sequential:
            spec["sequential"] = True
        if self.helpers:
            spec["helpers"] = [{"name": name, "path": path, "sha256": digest}
                               for name, path, digest in self.helpers]
        if self.dependencies:
            spec["dependencies"] = list(self.dependencies)
        return spec

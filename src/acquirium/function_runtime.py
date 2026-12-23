"""The runtime contract encoded in installed Acquirium Python modules."""

from __future__ import annotations

from contextlib import contextmanager
from functools import cache
from hashlib import sha256
from importlib import metadata
from importlib.abc import Loader, MetaPathFinder
from importlib.util import spec_from_loader
from pathlib import Path
import sys


@cache
def _execution_digest():
    """Cover package initialization and transitive worker imports.

    Root exports eagerly load the client and server adapters. Until these
    imports are isolated, include all installed Python sources except the
    CLI entry point. Workers and servers run immutable installs.
    """
    root = Path(__file__).parent
    digest = sha256()
    for path in sorted(root.rglob("*.py")):
        if path == root / "cli.py":
            continue
        digest.update(path.relative_to(root).as_posix().encode() + b"\0")
        digest.update(sha256(path.read_bytes()).digest())
    return digest.hexdigest()



def runtime_manifest(dependencies=()):
    """Identify the interpreter, adapters, and distributions the worker must use."""
    distributions = {}
    for name in sorted(set(dependencies) | {"polars", "pyarrow"}):
        try:
            distributions[name] = metadata.version(name)
        except metadata.PackageNotFoundError as error:
            raise ValueError(f"calculation dependency {name!r} is not installed") from error
    return {
        "interpreter": [sys.implementation.name, *sys.version_info[:3]],
        "adapter": _execution_digest(),
        "distributions": distributions,
    }


class _HelperModules(MetaPathFinder, Loader):
    """Load the captured helper sources within this calculation's invocation.

    A helper whose file is ``__init__.py`` is a package, so its captured
    submodules import through it.
    """

    def __init__(self, sources):
        self.sources = sources
        self.loaded = {}

    def find_spec(self, fullname, path, target=None):
        if fullname in self.sources:
            origin = self.sources[fullname][0]
            return spec_from_loader(fullname, self, origin=origin,
                                    is_package=Path(origin).name == "__init__.py")
        return None

    def create_module(self, spec):
        return None

    def exec_module(self, module):
        path, source = self.sources[module.__spec__.name]
        module.__file__ = path
        exec(compile(source, path, "exec"), module.__dict__)

    @contextmanager
    def installed(self):
        """Make imports local to this transform while the worker runs its function."""
        previous = {name: sys.modules.pop(name) for name in self.sources if name in sys.modules}
        sys.modules.update(self.loaded)
        sys.meta_path.insert(0, self)
        try:
            yield
        finally:
            self.loaded = {name: sys.modules.pop(name) for name in self.sources if name in sys.modules}
            sys.modules.update(previous)
            sys.meta_path.remove(self)


def load_calculation(namespace, source, path, entrypoint, window, ports, roles, sequential,
                     manifest, helpers):
    """Load an immutable calculation payload after checking its recorded runtime.

    The class's file runs under the wrapper module's name, never
    ``__main__``, so its ``if __name__ == "__main__":`` block does not run on
    the worker. Module-level code does run, so it must not need the server:
    instances declared there with ``aq.Query()`` leave their text unresolved
    until the server installs them.
    """
    from acquirium import functions

    actual = runtime_manifest(manifest["distributions"])
    if actual != manifest:
        changed = ", ".join(key for key in manifest if manifest[key] != actual[key])
        raise RuntimeError(f"calculation runtime changed ({changed}); run acquirium reload to install the transforms for this runtime")
    loader = _HelperModules(helpers)
    namespace["__file__"] = path
    with loader.installed():
        exec(compile(source, path, "exec"), namespace)
    calculate = functions.calculation(namespace[entrypoint], window, ports, roles, sequential=sequential)
    if not helpers:
        return calculate

    def call(frame, context):
        with loader.installed():
            return calculate(frame, context)

    # Batch methods can use the same locally captured imports as calculate,
    # including imports inside the method body. Release them before a retry.
    if hasattr(calculate, "__escapement_batch__"):
        def batch(rows, windows, inputs, context):
            """Keep the captured helpers installed for the entire batch."""
            with loader.installed():
                return calculate.__escapement_batch__(rows, windows, inputs, context)

        call.__escapement_batch__ = batch

    return call

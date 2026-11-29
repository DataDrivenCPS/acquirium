"""The runtime contract encoded in deployed Acquirium Python modules."""

from __future__ import annotations

from contextlib import contextmanager
from hashlib import sha256
from importlib import metadata
from importlib.abc import Loader, MetaPathFinder
from importlib.util import spec_from_loader
from pathlib import Path
import sys

from acquirium import functions


def runtime_manifest(dependencies=()):
    """Identify the interpreter, adapters, and distributions the worker must use."""
    distributions = {}
    for name in sorted(set(dependencies) | {"acquirium", "pandas", "polars", "pyarrow"}):
        try:
            distributions[name] = metadata.version(name)
        except metadata.PackageNotFoundError as error:
            raise ValueError(f"calculation dependency {name!r} is not installed") from error
    adapter = Path(functions.__file__).read_bytes()
    loader = Path(__file__).read_bytes()
    return {
        "interpreter": [sys.implementation.name, *sys.version_info[:3]],
        "adapter": sha256(adapter + loader).hexdigest(),
        "distributions": distributions,
    }


class _HelperModules(MetaPathFinder, Loader):
    """Load the declared helper source within this calculation's invocation."""

    def __init__(self, sources):
        self.sources = sources
        self.loaded = {}

    def find_spec(self, fullname, path, target=None):
        if fullname in self.sources:
            return spec_from_loader(fullname, self, origin=self.sources[fullname][0])
        return None

    def create_module(self, spec):
        return None

    def exec_module(self, module):
        path, source = self.sources[module.__spec__.name]
        module.__file__ = path
        exec(compile(source, path, "exec"), module.__dict__)

    @contextmanager
    def installed(self):
        """Make imports local to this app while the worker runs its function."""
        previous = {name: sys.modules.pop(name) for name in self.sources if name in sys.modules}
        sys.modules.update(self.loaded)
        sys.meta_path.insert(0, self)
        try:
            yield
        finally:
            self.loaded = {name: sys.modules.pop(name) for name in self.sources if name in sys.modules}
            sys.modules.update(previous)
            sys.meta_path.remove(self)


def load_calculation(namespace, source, path, entrypoint, window, ports, replaced, batch, manifest, helpers):
    """Load an immutable calculation payload after checking its recorded runtime."""
    actual = runtime_manifest(manifest["distributions"])
    if actual != manifest:
        changed = ", ".join(key for key in manifest if manifest[key] != actual[key])
        raise RuntimeError(f"calculation runtime changed ({changed}); redeploy the app for this runtime")
    loader = _HelperModules(helpers)
    namespace["__file__"] = path
    with loader.installed():
        exec(compile(source, path, "exec"), namespace)
    adapter = functions._epoch_batch_function if batch else functions._epoch_function
    calculate = adapter(namespace[entrypoint], window, ports, replaced)
    if not helpers:
        return calculate

    def call(frame, context):
        with loader.installed():
            return calculate(frame, context)

    return call

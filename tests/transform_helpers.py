"""Compiler-level transform declarations for tests whose inputs are raw SPARQL.

``aq.Transform`` and ``aq.CanonicalTransform`` instances compile query-DSL inputs to these
same ``Declaration`` objects, so tests of the compiler, the plan, and
recovery can build them directly with hand-written selections. Transforms are
installed as a configuration lists them: ``deploy`` adds to the installed
set and ``remove`` takes from it, each by applying the whole set.
"""
from hashlib import sha256
import importlib.util
from pathlib import Path
import sys

from acquirium.transform_spec import Pointwise
from acquirium.transforms import Declaration, Selection, stream_query
from acquirium.capture import capture, positional_parameters


def load(path):
    """Load the file at ``path`` as a script would, under a name unique to its contents."""
    path = Path(path)
    module_name = f"_test_app_{sha256(str(path.resolve()).encode() + path.read_bytes()).hexdigest()[:16]}"
    spec = importlib.util.spec_from_file_location(module_name, path)
    module = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(path.parent))
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(path.parent))
    return module


def captured(path, name):
    """Capture class ``name`` from the file at ``path``, as a transform instance does."""
    cls = getattr(load(path), name)
    parameters = positional_parameters(cls.calculate, name)
    return capture(cls, sequential=len(parameters) == 4)


def fixed_scope(uri):
    """A ``for_each`` selection with exactly one scope, ``uri``."""
    return Selection(f"SELECT ?scope WHERE {{ BIND(<{uri}> AS ?scope) }}", scope="scope")


def declare(name, inputs, outputs, function, window=None, *, scope=None, **options):
    """A transform ``Declaration``; pointwise unless ``window`` says otherwise.

    With ``scope`` (a URI or a selection), outputs attach to that scope.
    """
    if isinstance(scope, str):
        scope = fixed_scope(scope)
    options.setdefault("attach", scope is not None)
    return Declaration(name=name, inputs=inputs, outputs=outputs, function=function,
                       window=window or Pointwise(), scope=scope, **options)


def stream_input(ref):
    """Bind exactly one stream to every instance."""
    return Selection(stream_query(ref))


def _declaration(transform):
    if isinstance(transform, Declaration):
        return transform
    return Declaration.from_dict(transform) if isinstance(transform, dict) else transform.declaration()


def deploy(manager, *transforms):
    """Install ``transforms`` beside the installed ones and return their inspections."""
    declarations = dict(manager.transforms.state["transforms"])
    names = []
    for transform in map(_declaration, transforms):
        declarations[transform.name] = transform
        names.append(transform.name)
    manager.apply_transforms(list(declarations.values()))
    return [manager.transforms.inspect(name) for name in names]


def remove(manager, *names):
    """Remove the named transforms from the installed set."""
    declarations = dict(manager.transforms.state["transforms"])
    for name in names:
        del declarations[name]
    return manager.apply_transforms(list(declarations.values()))


def active(inspection):
    """The installed instances of a transform's inspection."""
    return [item for item in inspection["instances"] if "id" in item]

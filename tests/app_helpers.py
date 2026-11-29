"""Compiler-level app declarations for tests whose inputs are raw SPARQL.

``aq.App`` and ``aq.Canonical`` compile query-DSL inputs to these same
``Declaration`` objects, so tests of the compiler, the plan, and recovery can
build them directly with hand-written selections.
"""
from hashlib import sha256
import importlib.util
from pathlib import Path
import sys

from acquirium.app_spec import Pointwise
from acquirium.apps import Declaration, Selection
from acquirium.capture import capture


def captured(path, name):
    """Capture function ``name`` from the file at ``path``, as ``function=`` does.

    The file is loaded under a name derived from its path and contents, so a
    rewritten file loads its new definition.
    """
    path = Path(path)
    module_name = f"_test_app_{sha256(str(path.resolve()).encode() + path.read_bytes()).hexdigest()[:16]}"
    spec = importlib.util.spec_from_file_location(module_name, path)
    module = importlib.util.module_from_spec(spec)
    # Run it as a script would, with its own directory on the import path.
    sys.path.insert(0, str(path.parent))
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(path.parent))
    return capture(getattr(module, name))


def declaration(name, inputs, outputs, function, window=None, **options):
    """A ``Declaration``; pointwise unless ``window`` says otherwise."""
    return Declaration(name, inputs, outputs, function, window or Pointwise(), **options)


def stream_input(ref):
    """Select one stream into the app's single group."""
    return Selection(f"SELECT ?stream WHERE {{ BIND(<{ref}> AS ?stream) }}", group=None)

"""Capture an app function and the code it imports as a deployable identity.

An app's identity is its function's whole file, the local modules that file
imports, and the versions of the installed distributions it imports. Editing
any captured file, or upgrading a pinned distribution, makes a new identity,
and redeploying it recomputes the app's history.

Imports are read from the file's syntax tree, so every ``import`` statement
counts, including those inside functions and the ``__main__`` block:

- standard-library modules, and Acquirium itself, are part of the runtime
  and are not captured;
- a module beside the file, a module that no distribution owns (one found
  through ``PYTHONPATH``, say), or a distribution installed from a local
  directory, editable or not, is captured as source; its own imports are
  followed the same way;
- any other installed distribution has its version pinned.

An import the tree cannot show, such as ``importlib.import_module(name)``,
is not captured and fails on the worker unless the module is installed.
"""

from __future__ import annotations

import ast
from functools import cache
from hashlib import sha256
from importlib import metadata, util
import inspect
import json
from pathlib import Path
import sys
import types

from acquirium.app_spec import PythonFunction


def capture(function) -> PythonFunction:
    """Identify ``function`` by its file, entry point, and captured imports.

    The function must be defined with ``def`` at the top level of a ``.py``
    file. A sequential function takes a third parameter named ``previous``.
    Raises ``ValueError`` for a lambda, a nested function, or one defined in
    a REPL or notebook, and for an import that cannot be resolved.
    """
    if not isinstance(function, types.FunctionType):
        raise ValueError(f"function= takes a Python function, not {type(function).__name__}")
    name = function.__name__
    if name == "<lambda>" or function.__qualname__ != name:
        raise ValueError(f"app function {function.__qualname__!r} must be defined at the top level of its file")
    file = inspect.getsourcefile(function)
    path = Path(file).resolve() if file else None
    if path is None or path.suffix != ".py" or not path.is_file():
        raise ValueError(
            f"app function {name!r} must be defined in a .py file; "
            "functions from a REPL or notebook cannot be deployed"
        )
    source = path.read_bytes()
    tree = ast.parse(source, str(path))
    if not any(isinstance(node, ast.FunctionDef) and node.name == name for node in tree.body):
        raise ValueError(f"{path} does not define {name!r} at its top level")
    parameters = list(inspect.signature(function).parameters.values())
    positional = [item for item in parameters
                  if item.kind in (item.POSITIONAL_ONLY, item.POSITIONAL_OR_KEYWORD)]
    if len(positional) != len(parameters) or len(parameters) not in (2, 3) or (
        len(parameters) == 3 and parameters[2].name != "previous"
    ):
        raise ValueError(
            f"app function {name!r} must take (frame, context), "
            "or (frame, context, previous) to run sequentially"
        )
    helpers, dependencies = _imports(path, tree)
    return PythonFunction(
        str(path), sha256(source).hexdigest(), name, len(parameters) == 3,
        tuple(sorted(helpers)), tuple(sorted(dependencies)),
    )


def _imports(path, tree):
    """Follow imports from ``tree`` and the modules it captures."""
    helpers, dependencies = {}, set()
    root = path.parent
    pending = [(path, tree, None)]
    while pending:
        file, tree, package = pending.pop()
        for module in _imported(tree, package, file):
            top = module.split(".")[0]
            if top in sys.stdlib_module_names or top in ("__future__", "acquirium") or module in helpers:
                continue
            if _local(top, root) is not None:
                found = _local(module, root)
            else:
                distribution = _distribution(top)
                if distribution is not None and not _from_local_directory(distribution):
                    dependencies.add(distribution)
                    continue
                found = _installed(module)
                if found is None and distribution is not None:
                    # A local install without Python source, such as an extension.
                    dependencies.add(distribution)
                    continue
            if found is None:
                if module != top:
                    # "from package import name" may name an attribute, not a module.
                    continue
                raise ValueError(f"{file} imports {module!r}, which is not installed")
            source = found.read_bytes()
            helpers[module] = (module, str(found), sha256(source).hexdigest())
            package_name = module if found.name == "__init__.py" else module.rpartition(".")[0] or None
            pending.append((found, ast.parse(source, str(found)), package_name))
            # Importing "a.b" runs package "a" first, so capture it too.
            parent = module.rpartition(".")[0]
            if parent:
                pending.append((file, ast.parse(f"import {parent}"), None))
    return helpers.values(), dependencies


def _imported(tree, package, file):
    """Every module ``tree`` imports, with relative names resolved in ``package``.

    ``from a import b`` lists ``a`` and the candidate submodule ``a.b``.
    """
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                if package is None:
                    raise ValueError(f"{file} uses a relative import; app files are run as top-level modules")
                base = util.resolve_name("." * node.level + (node.module or ""), package)
            else:
                base = node.module
            yield base
            yield from (f"{base}.{alias.name}" for alias in node.names if alias.name != "*")


def _local(module, directory):
    """A module file beside the app file, as ``a.py`` or ``a/__init__.py``."""
    base = directory.joinpath(*module.split("."))
    for candidate in (base.with_suffix(".py"), base / "__init__.py"):
        if candidate.is_file():
            return candidate.resolve()
    return None


def _installed(module):
    """The source file of a module found on ``sys.path``, or None."""
    try:
        spec = util.find_spec(module)
    except (ImportError, ValueError):
        return None
    if spec is None or not spec.origin or not spec.origin.endswith(".py"):
        return None
    return Path(spec.origin).resolve()


@cache
def _owners():
    return metadata.packages_distributions()


def _distribution(top):
    """The installed distribution that provides import name ``top``, if any."""
    owners = _owners().get(top)
    return sorted(owners)[0] if owners else None


@cache
def _from_local_directory(distribution):
    """Whether ``distribution`` was installed from a local directory, editable
    or not, per its ``direct_url.json``. A local wheel or archive is pinned
    like any other installed distribution."""
    try:
        text = metadata.distribution(distribution).read_text("direct_url.json")
    except metadata.PackageNotFoundError:
        return False
    return bool(text) and "dir_info" in json.loads(text)

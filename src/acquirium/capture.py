"""Capture a transform class and the code it imports as an executable bundle.

The bundle is the whole file that defines the class, the local modules that
file imports, and the names of the installed distributions it imports. A
worker runs exactly these bytes, and the server checks their digests before
it installs them.

Imports are read from the file's syntax tree, so every ``import`` statement
counts, including those inside methods and the ``__main__`` block:

- standard-library modules, and Acquirium itself, are part of the runtime
  and are not captured;
- a module beside the file, a module that no distribution owns (one found
  through ``PYTHONPATH``, say), or a distribution installed from a local
  directory, editable or not, is captured as source; its own imports are
  followed the same way;
- any other installed distribution has its version pinned.

``importlib.import_module("name")`` with a literal name counts as an import.
One with a computed name cannot be followed: ``acquirium.fingerprint``
refuses the transform when its calculation reaches such a call.

The bundle is what a worker runs. Which edits recompute a transform's
history is decided by its fingerprint (``acquirium.fingerprint``), which
tracks only the definitions the transform reaches.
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

from acquirium.transform_spec import PythonFunction


def class_file(cls) -> tuple[Path, bytes, ast.Module]:
    """The ``.py`` file that defines ``cls`` at its top level, with its bytes
    and parse tree, so the caller need not read it again.

    Raises ``ValueError`` for a class nested in a function or another class,
    or one defined in a REPL or notebook.
    """
    if not isinstance(cls, type):
        raise ValueError(f"expected a class, not {type(cls).__name__}")
    name = cls.__name__
    if cls.__qualname__ != name:
        raise ValueError(f"class {cls.__qualname__!r} must be defined at the top level of its file")
    try:
        file = inspect.getsourcefile(cls)
    except TypeError:
        file = None
    # Another declaration of the same stem can now own sys.modules.
    # Methods keep the filename they were actually compiled from.
    module = sys.modules.get(cls.__module__)
    if not file or getattr(module, name, None) is not cls:
        files = {value.__code__.co_filename for value in vars(cls).values()
                 if isinstance(value, types.FunctionType)}
        file = files.pop() if len(files) == 1 else None
    path = Path(file).resolve() if file else None
    if path is None or path.suffix != ".py" or not path.is_file():
        raise ValueError(
            f"class {name!r} must be defined in a .py file; "
            "classes from a REPL or notebook cannot be installed"
        )
    source = path.read_bytes()
    tree = ast.parse(source, str(path))
    if not any(isinstance(node, ast.ClassDef) and node.name == name for node in tree.body):
        raise ValueError(f"{path} does not define class {name!r} at its top level")
    return path, source, tree


def positional_parameters(function, what) -> list[str]:
    """The parameter names of ``function``, which must all be positional."""
    if not isinstance(function, types.FunctionType):
        raise ValueError(f"{what} must be a method defined with def")
    parameters = list(inspect.signature(function).parameters.values())
    if any(item.kind not in (item.POSITIONAL_ONLY, item.POSITIONAL_OR_KEYWORD) for item in parameters):
        raise ValueError(f"{what} takes only positional parameters")
    return [item.name for item in parameters]


def capture(cls, *, sequential: bool = False) -> PythonFunction:
    """Bundle class ``cls`` with its file, its name, and the code it imports.

    ``sequential`` records whether the class's calculation reads its earlier
    results; the caller decides it from the method signature. Raises
    ``ValueError`` when the class has no file of its own or an import cannot
    be resolved.
    """
    path, source, tree = class_file(cls)
    helpers, dependencies = _imports(path, tree)
    return PythonFunction(
        str(path), sha256(source).hexdigest(), cls.__name__, sequential,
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

    ``from a import b`` lists ``a`` and the candidate submodule ``a.b``. A
    call to ``importlib.import_module`` or ``__import__`` with a string
    literal counts as an import of that module; with a computed name it
    cannot be followed, and fingerprinting refuses it.
    """
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and node.args:
            function, first = node.func, node.args[0]
            name = function.attr if isinstance(function, ast.Attribute) else getattr(function, "id", None)
            if (name in ("import_module", "__import__") and isinstance(first, ast.Constant)
                    and isinstance(first.value, str)):
                yield first.value
        elif isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                if package is None:
                    raise ValueError(f"{file} uses a relative import; transform files are run as top-level modules")
                base = util.resolve_name("." * node.level + (node.module or ""), package)
            else:
                base = node.module
            yield base
            yield from (f"{base}.{alias.name}" for alias in node.names if alias.name != "*")


def _local(module, directory):
    """A module file beside the transform file, as ``a.py`` or ``a/__init__.py``."""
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

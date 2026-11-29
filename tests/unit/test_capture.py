"""What an app function's identity captures: its file, local imports, and pins."""
from hashlib import sha256
import importlib.util
import sys

import pytest

from acquirium.capture import capture


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(path.parent))
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(path.parent))
    return module


def test_the_whole_file_local_modules_and_installed_versions_are_captured(tmp_path):
    (tmp_path / "helper.py").write_text("import json\nfrom shapes import square\n")
    (tmp_path / "shapes").mkdir()
    (tmp_path / "shapes" / "__init__.py").write_text("from .square import square\n")
    (tmp_path / "shapes" / "square.py").write_text("def square(x):\n    return x * x\n")
    app = tmp_path / "capture_app.py"
    app.write_text(
        "import polars as pl\nimport helper\n\n"
        "def calculate(frame, context):\n    import numpy\n    return {}\n\n"
        "def running(frame, context, previous):\n    return {}\n\n"
        "if __name__ == '__main__':\n    import pandas\n"
    )
    module = load(app, "capture_app")
    function = capture(module.calculate)
    assert function.sha256 == sha256(app.read_bytes()).hexdigest()
    assert function.entrypoint == "calculate" and not function.sequential
    assert [name for name, _, _ in function.helpers] == ["helper", "shapes", "shapes.square"]
    # Imports inside functions and the __main__ block count too.
    assert set(function.dependencies) == {"numpy", "pandas", "polars"}
    assert capture(module.running).sequential


def test_functions_without_a_file_or_with_other_signatures_are_rejected(tmp_path):
    with pytest.raises(ValueError, match="top level"):
        capture(lambda frame, context: {})
    app = tmp_path / "capture_bad.py"
    app.write_text(
        "def nested():\n    def inner(frame, context):\n        return {}\n    return inner\n\n"
        "def one(frame):\n    return {}\n\n"
        "def named(frame, context, state):\n    return {}\n\n"
        "def relative(frame, context):\n    from . import sibling\n"
    )
    module = load(app, "capture_bad")
    with pytest.raises(ValueError, match="top level"):
        capture(module.nested())
    for function in (module.one, module.named):
        with pytest.raises(ValueError, match=r"\(frame, context, previous\)"):
            capture(function)
    with pytest.raises(ValueError, match="relative import"):
        capture(module.relative)
    namespace = {}
    exec(compile("def typed(frame, context):\n    return {}\n", "<stdin>", "exec"), namespace)
    with pytest.raises(ValueError, match="REPL or notebook"):
        capture(namespace["typed"])


def test_an_unknown_import_fails_at_capture(tmp_path):
    app = tmp_path / "capture_missing.py"
    app.write_text("def calculate(frame, context):\n    import no_such_module_anywhere\n    return {}\n")
    module = load(app, "capture_missing")
    with pytest.raises(ValueError, match="no_such_module_anywhere.*not installed"):
        capture(module.calculate)

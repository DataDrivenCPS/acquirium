"""What a transform class's identity captures: its file, local imports, and pins."""
from dataclasses import replace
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
    transform = tmp_path / "capture_transform.py"
    transform.write_text(
        "import polars as pl\nimport helper\n\n"
        "class Calculate:\n"
        "    def calculate(self, inputs, context):\n        import numpy\n        return {}\n\n"
        "if __name__ == '__main__':\n    import pandas\n"
    )
    module = load(transform, "capture_transform")
    function = capture(module.Calculate, sequential=True)
    assert function.sha256 == sha256(transform.read_bytes()).hexdigest()
    assert function.entrypoint == "Calculate" and function.sequential
    assert [name for name, _, _ in function.helpers] == ["helper", "shapes", "shapes.square"]
    # Imports inside methods and the __main__ block count too.
    assert set(function.dependencies) == {"numpy", "pandas", "polars"}
    # Moving the files keeps the identity; changing a helper does not.
    moved = replace(function, path="/elsewhere/capture_transform.py",
                    helpers=tuple((name, f"/elsewhere/{name}.py", digest) for name, _, digest in function.helpers))
    assert moved.identity() == function.identity()
    edited = replace(function, helpers=((*function.helpers[0][:2], "0" * 64), *function.helpers[1:]))
    assert edited.identity() != function.identity()


def test_classes_without_a_file_of_their_own_are_rejected(tmp_path):
    with pytest.raises(ValueError, match="expected a class"):
        capture(lambda inputs, context: {})
    transform = tmp_path / "capture_bad.py"
    transform.write_text(
        "def nested():\n"
        "    class Inner:\n        def calculate(self, inputs, context):\n            return {}\n"
        "    return Inner\n\n"
        "class Outer:\n    class Inner:\n        pass\n\n"
        "class Relative:\n    def calculate(self, inputs, context):\n        from . import sibling\n"
    )
    module = load(transform, "capture_bad")
    for cls in (module.nested(), module.Outer.Inner):
        with pytest.raises(ValueError, match="top level"):
            capture(cls)
    with pytest.raises(ValueError, match="relative import"):
        capture(module.Relative)
    namespace = {}
    exec(compile("class Typed:\n    def calculate(self, inputs, context):\n        return {}\n",
                 "<stdin>", "exec"), namespace)
    with pytest.raises(ValueError, match="REPL or notebook"):
        capture(namespace["Typed"])


def test_an_unknown_import_fails_at_capture(tmp_path):
    transform = tmp_path / "capture_missing.py"
    transform.write_text(
        "class Calculate:\n"
        "    def calculate(self, inputs, context):\n        import no_such_module_anywhere\n        return {}\n"
    )
    module = load(transform, "capture_missing")
    with pytest.raises(ValueError, match="no_such_module_anywhere.*not installed"):
        capture(module.Calculate)

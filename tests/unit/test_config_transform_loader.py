"""Declaration files can share a stem and still load their own helpers."""
import sys
from pathlib import Path

import pytest

from acquirium.Server.config import load_target

_APP_SOURCE = "class {name}:\n    pass\n"


def test_files_with_one_stem_in_two_directories_take_turns_at_the_name(tmp_path: Path, monkeypatch):
    """Each loaded target keeps its own code when another file takes the same import name."""
    monkeypatch.setattr(sys, "path", list(sys.path))
    for folder, name in (("a", "First"), ("b", "Second")):
        (tmp_path / folder).mkdir()
        (tmp_path / folder / "shared_stem_transform.py").write_text(_APP_SOURCE.format(name=name))
    try:
        first = load_target("a/shared_stem_transform.py:First", base_dir=tmp_path)
        # Loading the same file again runs it again, under the same module.
        (tmp_path / "a" / "shared_stem_transform.py").write_text(_APP_SOURCE.format(name="First") + "EDITED = 1\n")
        again = load_target("a/shared_stem_transform.py:First", base_dir=tmp_path)
        assert again is not first and sys.modules["shared_stem_transform"].EDITED == 1
        second = load_target("b/shared_stem_transform.py:Second", base_dir=tmp_path)
        assert sys.modules["shared_stem_transform"].__file__ == str(tmp_path / "b" / "shared_stem_transform.py")
        assert again.__name__ == "First" and second.__name__ == "Second"
        back = load_target("a/shared_stem_transform.py:First", base_dir=tmp_path)
        assert back.__name__ == "First" and sys.modules["shared_stem_transform"].EDITED == 1
    finally:
        sys.modules.pop("shared_stem_transform", None)
    # Transform directories are searched after installed modules, never before.
    assert sys.path[-2:] == [str(tmp_path / "a"), str(tmp_path / "b")]


def test_files_with_one_stem_import_the_helpers_beside_them(tmp_path: Path, monkeypatch):
    """Sibling helpers stay local to each version. Installed modules take precedence."""
    monkeypatch.setattr(sys, "path", list(sys.path))
    for folder, value in (("v1", 1), ("v2", 2)):
        (tmp_path / folder).mkdir()
        (tmp_path / folder / "_test_cleaning_helpers.py").write_text(f"THRESHOLD = {value}\n")
        (tmp_path / folder / "_test_cleaning.py").write_text(
            "import _test_cleaning_helpers\nimport colorsys\nthreshold = _test_cleaning_helpers.THRESHOLD\n"
            "def current():\n    return _test_cleaning_helpers.THRESHOLD\n")
        (tmp_path / folder / "colorsys.py").write_text("raise RuntimeError('shadowed an installed module')\n")
    try:
        assert load_target("v1/_test_cleaning.py:threshold", base_dir=tmp_path) == 1
        v1 = load_target("v1/_test_cleaning.py:current", base_dir=tmp_path)
        assert load_target("v2/_test_cleaning.py:threshold", base_dir=tmp_path) == 2
        v2 = load_target("v2/_test_cleaning.py:current", base_dir=tmp_path)
        # Each loaded function keeps the helper its file imported.
        assert (v1(), v2()) == (1, 2)
        assert load_target("v1/_test_cleaning.py:threshold", base_dir=tmp_path) == 1
    finally:
        for name in ("_test_cleaning", "_test_cleaning_helpers"):
            sys.modules.pop(name, None)


def test_a_load_that_installs_nothing_restores_the_import_state(tmp_path: Path, monkeypatch):
    """A preview restores the previous modules and search path."""
    from acquirium.Server.config import declaration_imports

    monkeypatch.setattr(sys, "path", list(sys.path))
    for folder, name in (("v1", "First"), ("v2", "Second")):
        (tmp_path / folder).mkdir()
        (tmp_path / folder / "_test_stem.py").write_text(_APP_SOURCE.format(name=name) + "import _test_stem_helper\n")
        (tmp_path / folder / "_test_stem_helper.py").write_text(f"VERSION = {folder!r}\n")
    try:
        load_target("v1/_test_stem.py:First", base_dir=tmp_path)
        before = {name: sys.modules[name] for name in ("_test_stem", "_test_stem_helper")}
        path = list(sys.path)
        with declaration_imports():
            load_target("v2/_test_stem.py:Second", base_dir=tmp_path)
            assert sys.modules["_test_stem_helper"].VERSION == "v2"
        assert {name: sys.modules[name] for name in before} == before and sys.path == path
        with declaration_imports() as keep:
            load_target("v2/_test_stem.py:Second", base_dir=tmp_path)
            keep()
        assert sys.modules["_test_stem_helper"].VERSION == "v2"
        assert sys.path == path + [str(tmp_path / "v2")]
    finally:
        for name in ("_test_stem", "_test_stem_helper"):
            sys.modules.pop(name, None)


def test_config_app_file_named_like_an_installed_module_is_rejected(tmp_path: Path, monkeypatch):
    import colorsys

    monkeypatch.setattr(sys, "path", list(sys.path))
    (tmp_path / "colorsys.py").write_text(_APP_SOURCE.format(name="Shadow"))
    with pytest.raises(ValueError, match="would import as 'colorsys'"):
        load_target("./colorsys.py:Shadow", base_dir=tmp_path)
    assert sys.modules["colorsys"] is colorsys
    assert str(tmp_path) not in sys.path


def test_app_file_uses_cwd_and_can_import_siblings(tmp_path: Path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", list(sys.path))
    directory = tmp_path / "calculations"
    directory.mkdir()
    module_name, sibling = "_test_acquirium_app_factory", "_test_acquirium_app_constants"
    (directory / f"{sibling}.py").write_text("VALUE = 42\n")
    (directory / f"{module_name}.py").write_text(f"from {sibling} import VALUE\nresult = VALUE\n")
    try:
        assert load_target(f"calculations/{module_name}.py:result") == 42
    finally:
        sys.modules.pop(module_name, None)
        sys.modules.pop(sibling, None)


def test_declaration_locations_name_one_file_however_it_is_spelled(tmp_path: Path):
    from acquirium.Server.config import declaration_location

    (tmp_path / "v1").mkdir()
    (tmp_path / "v1" / "cleaning.py").write_text("cleaner = 1\n")
    (tmp_path / "linked").symlink_to(tmp_path / "v1")
    spellings = ["v1/cleaning.py:cleaner", "./v1//cleaning.py:cleaner",
                 f"{tmp_path}/v1/cleaning.py:cleaner", "linked/cleaning.py:cleaner",
                 "v1/../v1/cleaning.py:cleaner"]
    # Every spelling resolves to the same file, written relative to the config directory.
    assert {declaration_location(spec, base_dir=tmp_path) for spec in spellings} == {"v1/cleaning.py:cleaner"}
    # A different target in the same file is a different declaration.
    assert declaration_location("v1/cleaning.py:other", base_dir=tmp_path) == "v1/cleaning.py:other"
    # A file outside the configuration's directory keeps its absolute path.
    outside = tmp_path.parent / f"{tmp_path.name}_outside.py"
    assert declaration_location(f"{outside}:x", base_dir=tmp_path) == f"{outside.resolve().as_posix()}:x"
    # A module spec keeps its dotted name.
    assert declaration_location("acquirium.examples.cleaning:cleaner", base_dir=tmp_path) == \
        "acquirium.examples.cleaning:cleaner"

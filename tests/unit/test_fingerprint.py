"""Which edits change a transform's calculation fingerprint.

The fixture is a soft-sensor file with three transforms that share helper
modules, the way a developer keeps several sensors in one file. Each case
edits one thing and checks which transforms' fingerprints change.
"""
import importlib.util
import itertools
import json
from pathlib import Path
import subprocess
import sys

import pytest

from acquirium.capture import capture
from acquirium.fingerprint import fingerprint

SENSORS = '''\
"""Soft sensors for one building."""
import numpy as np
import acquirium as aq
import helpers
from helpers import remove_outliers as clip

THRESHOLD = 3.0
SCALE = 2.0


def unrelated():
    return "not used by any transform"


class Cleaning(aq.Transform):
    def calculate(self, inputs, context):
        (frame,) = inputs.values()
        kept = clip(frame["value"], THRESHOLD)
        return {"clean": kept.mean()}


class Hourly(aq.Transform):
    def calculate(self, inputs, context):
        (frame,) = inputs.values()
        return {"mean": helpers.mean(frame["value"]) * SCALE}


class Score(aq.Transform):
    def calculate(self, inputs, context):
        import scoring
        (frame,) = inputs.values()
        return {"score": float(np.std(frame["value"])) * scoring.weight()}


if __name__ == "__main__":
    print(unrelated())
'''

HELPERS = '''\
from shared import tolerance


def remove_outliers(values, threshold):
    centre = values.mean()
    return values.filter((values - centre).abs() <= threshold * tolerance())


def mean(values):
    return values.mean()


def unrelated_helper():
    return 1
'''

SHARED = '''\
def tolerance():
    return 1.0
'''

SCORING = '''\
def weight():
    return 0.5
'''

NAMES = ("Cleaning", "Hourly", "Score")
_loads = itertools.count()


def write_fixture(directory):
    for name, text in [("sensors", SENSORS), ("helpers", HELPERS), ("shared", SHARED), ("scoring", SCORING)]:
        (directory / f"{name}.py").write_text(text)


def manifests(directory):
    """Capture each transform of ``sensors.py`` as it is now, and return its
    fingerprint manifest by class name."""
    path = directory / "sensors.py"
    # Import the helpers as they are now, not as an earlier load cached them.
    for name in ("helpers", "shared", "scoring"):
        sys.modules.pop(name, None)
    spec = importlib.util.spec_from_file_location(f"sensors_{next(_loads)}", path)
    module = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(directory))
    try:
        spec.loader.exec_module(module)
        functions = {name: capture(getattr(module, name)) for name in NAMES}
    finally:
        sys.path.remove(str(directory))
    return {name: fingerprint(function.to_dict(), read) for name, function in functions.items()}


def read(spec):
    return Path(spec["path"]).read_bytes()


def edit(directory, file, old, new):
    path = directory / file
    text = path.read_text()
    assert old in text, old
    path.write_text(text.replace(old, new))


@pytest.mark.parametrize("file, old, new, rebuilt", [
    # One transform's own calculation.
    ("sensors.py", '* scoring.weight()', '* scoring.weight() + 1', {"Score"}),
    # A function no transform uses.
    ("sensors.py", '"not used by any transform"', '"still not used"', set()),
    # A constant only Cleaning reads.
    ("sensors.py", "THRESHOLD = 3.0", "THRESHOLD = 2.5", {"Cleaning"}),
    # A helper imported under an alias, and one used as an attribute.
    ("helpers.py", "centre = values.mean()", "centre = values.median()", {"Cleaning"}),
    ("helpers.py", "    return values.mean()\n", "    return values.mean() + 0\n", {"Hourly"}),
    # A helper Cleaning reaches only through remove_outliers.
    ("shared.py", "return 1.0", "return 1.5", {"Cleaning"}),
    # A helper imported inside a method.
    ("scoring.py", "return 0.5", "return 0.25", {"Score"}),
    # A helper in a shared module that no transform uses.
    ("helpers.py", "return 1\n", "return 2\n", set()),
    # Comments, blank lines and formatting.
    ("sensors.py", "class Hourly(aq.Transform):\n",
     "# Hourly means.\n\n\nclass Hourly( aq.Transform ):  # the mean\n", set()),
    ("helpers.py", "def mean(values):\n", "def mean(values):   # plain\n\n", set()),
    # The __main__ block never runs on a worker.
    ("sensors.py", "print(unrelated())", "print(unrelated(), 2)", set()),
    # Renaming a local variable is a different program.
    ("sensors.py", "kept = clip(frame[\"value\"], THRESHOLD)\n        return {\"clean\": kept.mean()}",
     "remaining = clip(frame[\"value\"], THRESHOLD)\n        return {\"clean\": remaining.mean()}",
     {"Cleaning"}),
    # Moving a definition within the file: SCALE now follows the classes.
    ("sensors.py", "SCALE = 2.0\n", "", set()),
])
def test_an_edit_changes_only_the_transforms_that_reach_it(tmp_path, file, old, new, rebuilt):
    write_fixture(tmp_path)
    before = manifests(tmp_path)
    edit(tmp_path, file, old, new)
    if old == "SCALE = 2.0\n":
        (tmp_path / file).write_text((tmp_path / file).read_text() + "\nSCALE = 2.0\n")
    after = manifests(tmp_path)
    changed = {name for name in NAMES if before[name]["fingerprint"] != after[name]["fingerprint"]}
    assert changed == rebuilt


def test_the_manifest_names_what_each_transform_reaches(tmp_path):
    write_fixture(tmp_path)
    found = manifests(tmp_path)
    cleaning = found["Cleaning"]
    # The class, the constant and the alias in its file; the helper and the
    # helper behind it in theirs. Nothing it does not use.
    assert set(cleaning["definitions"]) == {"sensors.py", "helpers.py", "shared.py"}
    assert set(cleaning["definitions"]["sensors.py"]) == {"Cleaning", "THRESHOLD", "clip", "aq"}
    assert set(cleaning["definitions"]["helpers.py"]) == {"remove_outliers", "tolerance"}
    assert set(cleaning["definitions"]["shared.py"]) == {"tolerance"}
    assert cleaning["distributions"] == [] and cleaning["widened"] == []
    # Only Score uses numpy, so only Score pins it.
    assert found["Score"]["distributions"] == ["numpy"]
    assert set(found["Score"]["definitions"]) == {"sensors.py", "scoring.py"}
    assert set(found["Hourly"]["definitions"]["helpers.py"]) == {"mean"}


def test_a_fresh_process_computes_the_same_fingerprints(tmp_path):
    write_fixture(tmp_path)
    here = {name: manifest["fingerprint"] for name, manifest in manifests(tmp_path).items()}
    script = (
        "import json, sys\n"
        f"sys.path.insert(0, {str(Path(__file__).parent)!r})\n"
        "from pathlib import Path\n"
        "from test_fingerprint import manifests\n"
        f"found = manifests(Path({str(tmp_path)!r}))\n"
        "print(json.dumps({name: m['fingerprint'] for name, m in found.items()}))\n"
    )
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)
    assert json.loads(result.stdout) == here


def test_a_dynamic_lookup_widens_to_the_module(tmp_path):
    write_fixture(tmp_path)
    edit(tmp_path, "sensors.py", "return {\"mean\": helpers.mean(frame[\"value\"]) * SCALE}",
         "return {\"mean\": getattr(helpers, context.get(\"how\", \"mean\"))(frame[\"value\"]) * SCALE}")
    before = manifests(tmp_path)
    hourly = before["Hourly"]
    assert hourly["definitions"]["helpers.py"] == {"(whole module)": hourly["definitions"]["helpers.py"]["(whole module)"]}
    assert hourly["widened"] == ["helpers.py: sensors.py Hourly uses helpers as a value"]
    # Now every helper in the module counts for Hourly, and still not for Score.
    edit(tmp_path, "helpers.py", "return 1\n", "return 2\n")
    after = manifests(tmp_path)
    assert after["Hourly"]["fingerprint"] != hourly["fingerprint"]
    assert after["Score"]["fingerprint"] == before["Score"]["fingerprint"]


def test_globals_and_undefined_names_widen_to_their_module(tmp_path):
    write_fixture(tmp_path)
    edit(tmp_path, "sensors.py", "kept = clip(frame[\"value\"], THRESHOLD)",
         "kept = clip(frame[\"value\"], globals()[\"THRESHOLD\"])")
    cleaning = manifests(tmp_path)["Cleaning"]
    assert cleaning["widened"] == ["sensors.py: sensors.py Cleaning calls globals()"]
    assert "(whole module)" in cleaning["definitions"]["sensors.py"]


def test_a_computed_import_is_refused_with_a_fix(tmp_path):
    write_fixture(tmp_path)
    edit(tmp_path, "sensors.py", "        import scoring\n",
         "        import importlib\n        scoring = importlib.import_module(context['module'])\n")
    with pytest.raises(ValueError, match=r"sensors.py, line \d+: sensors.py Score imports a module "
                                         r"whose name is computed.*import the module with an import statement"):
        manifests(tmp_path)
    # A literal name is followed like an import statement.
    edit(tmp_path, "sensors.py", "importlib.import_module(context['module'])", "importlib.import_module('scoring')")
    score = manifests(tmp_path)["Score"]
    assert score["definitions"]["scoring.py"] == {"(whole module)": score["definitions"]["scoring.py"]["(whole module)"]}


def test_top_level_statements_count_for_every_transform_of_their_module(tmp_path):
    write_fixture(tmp_path)
    before = manifests(tmp_path)
    # A configuration call at load time can change any calculation.
    edit(tmp_path, "helpers.py", "def mean(values):", "np_settings = {}\nnp_settings.update(precise=True)\n\n\ndef mean(values):")
    after = manifests(tmp_path)
    assert {name for name in NAMES if before[name]["fingerprint"] != after[name]["fingerprint"]} == set(NAMES)
    assert "(top level)" in after["Cleaning"]["definitions"]["helpers.py"]


# Load-time code: a definition's value, class body, decorators and defaults
# run as the module loads and can change what another definition holds.

CLASS = '''

class T(aq.Transform):
    def calculate(self, inputs, context):
        return {"out": READS}
'''


def fingerprint_of(directory, body, reads="VALUE", name="T"):
    """The fingerprint of class ``name`` in a module of ``body`` and a class
    ``T`` returning ``reads``."""
    from tests.transform_helpers import captured

    path = directory / f"m{next(_loads)}.py"
    path.write_text("import acquirium as aq\n" + body + CLASS.replace("READS", reads))
    return fingerprint(captured(path, name).to_dict(), read)


@pytest.mark.parametrize("before, after, reads", [
    # Which binding a load-time read sees depends on order.
    ("X = 1\nVALUE = X\nX = 2\n", "X = 1\nX = 2\nVALUE = X\n", "VALUE"),
    # Only "if __name__ == '__main__':" without else never runs on a worker.
    ("VALUE = 0\nif __name__ != '__main__':\n    VALUE = 1\n",
     "VALUE = 0\nif __name__ != '__main__':\n    VALUE = 2\n", "VALUE"),
    ("VALUE = 0\nif __name__ == '__main__':\n    pass\nelse:\n    VALUE = 1\n",
     "VALUE = 0\nif __name__ == '__main__':\n    pass\nelse:\n    VALUE = 2\n", "VALUE"),
    # An assignment whose value changes an object the transform reads,
    # directly or through another name for it.
    ("X = [1]\nother = X.append(2)\nVALUE = sum(X)\n", "X = [1]\nother = X.append(3)\nVALUE = sum(X)\n", "VALUE"),
    ("X = [1]\nY = X\nother = Y.append(2)\n", "X = [1]\nY = X\nother = Y.append(3)\n", "sum(X)"),
    # A decorator that registers what it decorates.
    ("REG = []\ndef register(f):\n    REG.append(f)\n    return f\n@register\ndef a():\n    pass\n",
     "REG = []\ndef register(f):\n    REG.append(f)\n    return f\n@register\ndef a():\n    pass\n"
     "@register\ndef b():\n    pass\n", "len(REG)"),
    # A function, called as the module loads, that assigns a global.
    ("LIMIT = 1\ndef setup():\n    global LIMIT\n    LIMIT = 5\ndone = setup()\n",
     "LIMIT = 1\ndef setup():\n    global LIMIT\n    LIMIT = 6\ndone = setup()\n", "LIMIT"),
    # Class bodies and default arguments run as the module loads.
    ("X = [1]\nclass C:\n    X.append(2)\n", "X = [1]\nclass C:\n    X.append(3)\n", "sum(X)"),
    ("X = [1]\ndef f(a=X.append(2)):\n    pass\n", "X = [1]\ndef f(a=X.append(3)):\n    pass\n", "sum(X)"),
    # Constructing a local class with a construction hook runs its code.
    ("X = [1]\nclass C:\n    def __init__(self):\n        X.append(2)\nc = C()\n",
     "X = [1]\nclass C:\n    def __init__(self):\n        X.append(3)\nc = C()\n", "sum(X)"),
    # Storing into an object, as a plain assignment's side effect.
    ("X = {}\nother = X.setdefault('k', 1)\n", "X = {}\nother = X.setdefault('k', 2)\n", "X['k']"),
])
def test_load_time_code_that_reaches_what_a_transform_reads_counts(tmp_path, before, after, reads):
    first = fingerprint_of(tmp_path, before, reads)
    second = fingerprint_of(tmp_path, after, reads)
    assert first["fingerprint"] != second["fingerprint"]


def test_reordering_counts_only_where_order_can_matter(tmp_path):
    # With one binding per name and no load-time effects, moving a
    # definition changes nothing ...
    plain = "SCALE = 2.0\ndef helper():\n    return SCALE\n"
    moved = "def helper():\n    return SCALE\nSCALE = 2.0\n"
    assert (fingerprint_of(tmp_path, plain, "helper()")["fingerprint"]
            == fingerprint_of(tmp_path, moved, "helper()")["fingerprint"])
    # ... but with a name bound twice, the order is part of the calculation,
    # and the manifest says the order changed rather than a definition.
    twice = "X = 1\nVALUE = X\nX = 2\n"
    first = fingerprint_of(tmp_path, twice)
    second = fingerprint_of(tmp_path, "X = 1\nX = 2\nVALUE = X\n")
    (found_1,), (found_2,) = first["definitions"].values(), second["definitions"].values()
    changed = {name for name in found_1 if found_1[name] != found_2.get(name)}
    assert changed == {"(statement order)"}


ORDINARY = '''import numpy as np
import acquirium as aq

THRESHOLD = 3.0
WEIGHTS = np.array([1.0, 2.0])
wave = aq.Query().measurement(alias="wave", uri="urn:example:wave")


class Cleaning(aq.Transform):
    inputs = ("wave",)
    window = aq.FixedBucket("1h")
    outputs = {"clean": aq.Output()}

    def calculate(self, inputs, context):
        return {"clean": float(np.clip(inputs["wave"]["value"][0], 0, THRESHOLD))}


class Score(aq.Transform):
    inputs = ("wave",)
    window = aq.Rolling(lookback="4h", step="1h")
    outputs = {"score": aq.Output()}

    def calculate(self, inputs, context):
        return {"score": float(np.dot(WEIGHTS, [1.0, THRESHOLD]))}


cleaning = Cleaning(name="cleaning", for_each=wave, inputs={"wave": wave})
score = Score(name="score", for_each=wave, inputs={"wave": wave})
'''


@pytest.mark.parametrize("old, new, rebuilt", [
    # Each class alone, though both use numpy and the constant.
    ("0, THRESHOLD)", "1, THRESHOLD)", {"Cleaning"}),
    ("[1.0, THRESHOLD]", "[2.0, THRESHOLD]", {"Score"}),
    ("WEIGHTS = np.array([1.0, 2.0])", "WEIGHTS = np.array([1.0, 3.0])", {"Score"}),
    ("THRESHOLD = 3.0", "THRESHOLD = 4.0", {"Cleaning", "Score"}),
    # Declaring the instances is configuration, not calculation.
    ('score = Score(name="score"', 'score = Score(name="scores"', set()),
    ('uri="urn:example:wave"', 'uri="urn:example:other"', set()),
    # Library calls in class bodies and constants change nothing of the bundle.
    ('window = aq.FixedBucket("1h")', 'window = aq.FixedBucket("2h")', {"Cleaning"}),
])
def test_ordinary_transforms_in_one_file_stay_independent(tmp_path, old, new, rebuilt):
    from tests.transform_helpers import captured

    path = tmp_path / "ordinary.py"

    def fingerprints():
        path.write_text(text)
        return {name: fingerprint(captured(path, name).to_dict(), read)["fingerprint"]
                for name in ("Cleaning", "Score")}

    text = ORDINARY
    before = fingerprints()
    assert old in text
    text = ORDINARY.replace(old, new)
    after = fingerprints()
    assert {name for name in before if before[name] != after[name]} == rebuilt


def test_a_library_imported_for_its_effect_is_pinned_for_every_transform(tmp_path):
    # pyarrow is imported but never read: importing it is the point.
    found = fingerprint_of(tmp_path, "import pyarrow  # registers extension types\nVALUE = 1\n")
    assert found["distributions"] == ["pyarrow"]
    # A library some definition reads is pinned only where it is read.
    found = fingerprint_of(tmp_path, "import pyarrow\nVALUE = 1\ndef other():\n    return pyarrow\n")
    assert found["distributions"] == []


@pytest.mark.parametrize("expression, reason", [
    ("vars()['VALUE']", "calls vars()"),
    ("sys.modules[__name__].VALUE", "reads sys.modules"),
])
def test_reading_a_namespace_as_a_mapping_widens_to_the_module(tmp_path, expression, reason):
    found = fingerprint_of(tmp_path, "import sys\nVALUE = 1\nOTHER = 2\n", expression)
    (widened,) = found["widened"]
    assert widened.endswith(reason)


def test_in_place_update_through_load_time_alias(tmp_path):
    """An augmented assignment can mutate the object a calculation reads."""
    write_fixture(tmp_path)
    edit(tmp_path, "sensors.py", "SCALE = 2.0",
         "FACTORS = []\nalias = FACTORS\nalias += [2.0]\nSCALE = FACTORS[0]")
    before = manifests(tmp_path)
    edit(tmp_path, "sensors.py", "alias += [2.0]", "alias += [3.0]")
    after = manifests(tmp_path)
    assert {name for name in NAMES if before[name]["fingerprint"] != after[name]["fingerprint"]} == {"Hourly"}


def test_only_declaration_imports_can_ignore_release_changes(tmp_path):
    """An ordinary base class is covered by the adapter, arbitrary API use also pins the release."""
    assert fingerprint_of(tmp_path, "VALUE = 1\n")["distributions"] == []
    for expression in ("aq.init()", "getattr(aq, 'init')", "vars()['aq'].init()"):
        assert "acquirium" in fingerprint_of(tmp_path, "", expression)["distributions"]


def test_execution_identity_covers_dispatch_timestamps_and_initialization(tmp_path, monkeypatch):
    """A new CLI alone can reuse a wrapper. Worker source changes invalidate it."""
    from acquirium import function_runtime as runtime

    monkeypatch.setattr(runtime, "__file__", str(tmp_path / "function_runtime.py"))
    digest = runtime._execution_digest.__wrapped__
    previous = digest()
    (tmp_path / "cli.py").write_text("new help")
    assert digest() == previous
    for name in ("__init__.py", "functions.py", "function_runtime.py", "declarations.py", "internals/timestamps.py"):
        path = tmp_path / name
        path.parent.mkdir(exist_ok=True)
        path.write_text("changed")
        assert digest() != previous
        previous = digest()


def test_retained_bundle_requires_even_unused_imports():
    """The old file imports a library the new declaration no longer needs."""
    from acquirium.function_runtime import runtime_manifest
    from acquirium.transform_spec import PythonFunction
    from acquirium.transforms import _pinned

    old = PythonFunction("old.py", "digest", "T", dependencies=("unavailable-example-library",))
    assert not _pinned(runtime_manifest(), old)

"""Several soft sensors in one file: what each edit rebuilds, what preview
says first, and what keeps running across redeployment, restart and late
corrections."""

from contextlib import contextmanager

from tests.epoch_helpers import epoch_server, value
from tests.transform_helpers import captured, declare, stream_input

from acquirium import function_runtime
from acquirium.transform_spec import FixedBucket
from acquirium.transforms import Output, Selection, output_query, output_reference
from acquirium.views import deployment_preview
from acquirium.internals.models import compute_stream_uri

SENSORS = '''\
import numpy as np
import acquirium as aq
import helpers

OFFSET = 1.0


class Cleaning(aq.Transform):
    def calculate(self, inputs, context):
        return {"out": helpers.double(inputs["raw"]["value"][0])}


class Score(aq.Transform):
    def calculate(self, inputs, context):
        return {"out": float(np.float64(inputs["raw"]["value"][0]) + OFFSET)}


class Alarm(aq.Transform):
    def calculate(self, inputs, context):
        return {"out": float(inputs["clean"]["value"][0] > 25)}
'''

HELPERS = '''\
def double(x):
    return 2 * x


def unrelated():
    return 0
'''

SCOPE = "urn:hall"


def edit(path, old, new):
    text = path.read_text()
    assert old in text, old
    path.write_text(text.replace(old, new))


def test_one_edit_rebuilds_only_what_it_reaches(tmp_path):
    code = tmp_path / "code"
    code.mkdir()
    sensors, helpers = code / "sensors.py", code / "helpers.py"
    sensors.write_text(SENSORS)
    # The public helper module re-exports the calculation from another file.
    implementation = code / "calibration.py"
    implementation.write_text(HELPERS)
    helpers.write_text("from calibration import double\n")
    raw = str(compute_stream_uri("probe", "temperature"))

    def declarations(score_window=None):
        """Capture every transform from the files as they are now."""
        cleaning = declare("cleaning", {"raw": stream_input(raw)}, {"out": Output()},
                           captured(sensors, "Cleaning"), scope=SCOPE)
        score = declare("score", {"raw": stream_input(raw)}, {"out": Output()},
                        captured(sensors, "Score"), score_window, scope=SCOPE)
        cleaned = Selection(output_query("cleaning", "out"), scope="scope", upstream="cleaning",
                            upstream_port="out", depends_on=("cleaning",))
        alarm = declare("alarm", {"clean": cleaned}, {"out": Output()}, captured(sensors, "Alarm"), scope=SCOPE)
        return [cleaning, score, alarm]

    def functions(manager):
        """Each transform's installed plan function and the file digest it runs."""
        plan = manager.core.engine.snapshot().plan()
        return {row["id"]: (row["definition"]["function"]["digest"],
                            row["annotations"]["transform"]["function"]["sha256"]) for row in plan["templates"]}

    shown = []

    def preview(manager, transforms):
        """Each transform's report and its one instance's work, by name. The
        text ``reload --dry-run`` prints goes to ``shown``."""
        reports = manager.transforms.apply(transforms, dry_run=True)["transforms"]
        shown[:] = deployment_preview(reports)
        return {report["name"]: (report, report["instances"][0]["work"]) for report in reports}

    def write(manager, reading, request_id):
        receipt = manager.insert_timeseries_batch("probe", {"temperature": [(1000, reading)]},
                                                  request_id=request_id).receipt
        return manager.core.wait(receipt, built=True)

    def out(snapshot, name):
        return value(snapshot, output_reference(name, SCOPE, "out"), 1000)

    with epoch_server(tmp_path / "data") as (manager, _, client):
        client.register_streams([dict(source_id="probe", stream_name="temperature", value_kind="numeric",
                                      property_uri=f"{SCOPE}:point")])
        manager.apply_transforms(declarations())
        snapshot = write(manager, 10, "first")
        assert [out(snapshot, name) for name in ("cleaning", "score", "alarm")] == [20, 11, 0]
        installed = functions(manager)

        # Edit Score, and a helper nothing uses. Preview names only Score,
        # and the definition that changed.
        edit(sensors, "+ OFFSET)", "+ OFFSET * 2)")
        edit(implementation, "return 0", "return 1")
        found = preview(manager, declarations())
        report, score = found["score"]
        assert (score["change"], score["reasons"]) == ("redefined", ["function_changed"])
        assert report["code"]["changed"] == ["sensors.py → Score"]
        assert (score["calculate"], score["windows"], score["output_rows"]) == ([(1000, 1001)], 1, 1)
        assert all(found[name][1]["change"] == "unchanged" and not found[name][1]["may_change"]
                   for name in ("cleaning", "alarm"))
        manager.apply_transforms(declarations())
        after = functions(manager)
        # Cleaning and Alarm keep the wrapper, and the file snapshot, they ran before.
        assert {name: after[name] for name in ("cleaning", "alarm")} == \
            {name: installed[name] for name in ("cleaning", "alarm")}
        assert after["score"] != installed["score"]
        assert out(manager.core.engine.snapshot(), "score") == 12
        # A snapshot holds the engine open, so let go of it before restarting.
        del snapshot

    # Restart: the installed wrappers are what recovery adopts.
    with epoch_server(tmp_path / "data") as (manager, _, client):
        assert functions(manager) == after
        # A late correction after the unrelated edits: each result agrees
        # with calculating it afresh from the files now on disk.
        snapshot = write(manager, 15, "correction")
        assert [out(snapshot, name) for name in ("cleaning", "score", "alarm")] == [30, 17, 1]
        # Reinstalling the same files keeps every wrapper.
        manager.apply_transforms(declarations())
        assert functions(manager) == after

        # A helper Cleaning uses: Cleaning is redefined, and Alarm, which
        # reads it, may change through it.
        edit(implementation, "return 2 * x", "return 3 * x")
        found = preview(manager, declarations())
        report, cleaning = found["cleaning"]
        assert (cleaning["change"], report["code"]["changed"]) == ("redefined", ["calibration.py → double"])
        alarm = found["alarm"][1]
        assert (alarm["change"], alarm["may_change"]) == ("unchanged", True)
        assert alarm["affected_by"] == [{"transform": "cleaning", "scope": SCOPE}]
        assert found["score"][1]["change"] == "unchanged"
        # Alarm reads Cleaning's one window: that is its potential work.
        assert (alarm["potential"]["windows"], alarm["potential"]["uncertain"]) == (1, False)
        assert alarm["potential"]["anchors"] == cleaning["calculate"]
        text = "\n".join(shown)
        assert text.startswith("Deployment preview\n  1 redefined · 1 potentially affected downstream · 1 unchanged")
        assert "  cleaning             redefined · ≤ 1 window · ≤ 1 input row" in text
        assert "Function changed: calibration.py → double" in text
        assert "Potential downstream work: only where what it reads changes\n" \
               "  alarm                1 instance via cleaning · ≤ 1 window" in text
        manager.apply_transforms(declarations())
        assert out(manager.core.engine.snapshot(), "cleaning") == 45

        # A new window regenerates Score's wrapper, but its calculation is
        # the same: preview says the window changed, not the function.
        found = preview(manager, declarations(FixedBucket("1s")))
        report, score = found["score"]
        assert (score["change"], score["reasons"]) == ("redefined", ["window_changed"])
        assert report["code"] is None
        assert report["fields"]["window"][1]["kind"] == "fixed"

        # A new numpy version is a new calculation for Score only, which
        # uses it; nothing else pins numpy.
        with _numpy_version("999.0"):
            found = preview(manager, declarations())
        report, score = found["score"]
        assert (score["change"], score["reasons"]) == ("redefined", ["function_changed"])
        assert list(report["code"]["distributions"]) == ["numpy"]
        assert report["code"]["distributions"]["numpy"][1] == "999.0"
        assert found["cleaning"][1]["change"] == "unchanged"


@contextmanager
def _numpy_version(version):
    """Report another installed numpy version to the runtime manifest."""
    real = function_runtime.metadata.version
    original = function_runtime.metadata

    class Metadata:
        PackageNotFoundError = original.PackageNotFoundError

        @staticmethod
        def version(name):
            return version if name == "numpy" else real(name)

    function_runtime.metadata = Metadata
    try:
        yield
    finally:
        function_runtime.metadata = original


def test_scope_move_reports_removed_outputs_and_reuses_runtime(tmp_path, monkeypatch):
    """Changing a scope must expose the old output and its exact retraction."""
    from acquirium import transforms

    path = tmp_path / "sensor.py"
    path.write_text("import acquirium as aq\nclass T(aq.Transform):\n"
                    "    def calculate(self, inputs, context):\n        return {'out': 1.0}\n")
    stream = str(compute_stream_uri("probe", "temperature"))

    def sensor(scope):
        return declare("temperature", {"raw": stream_input(stream)}, {"out": Output()},
                       captured(path, "T"), scope=scope)

    with epoch_server(tmp_path / "data") as (manager, _, client):
        client.register_streams([dict(source_id="probe", stream_name="temperature", value_kind="numeric",
                                      property_uri="urn:point")])
        manager.apply_transforms([sensor("urn:first")])
        before = manager.core.engine.snapshot().plan()
        assert "acquirium" not in before["templates"][0]["annotations"]["runtime"]["distributions"]
        version = function_runtime.metadata.version
        monkeypatch.setattr(function_runtime.metadata, "version",
                            lambda name: "999" if name == "acquirium" else version(name))
        report, = manager.transforms.preview([sensor("urn:first")])
        assert report["instances"][0]["work"]["change"] == "unchanged"
        manager.apply_transforms([sensor("urn:first")])
        assert manager.core.engine.snapshot().plan() == before
        receipt = manager.insert_timeseries_batch("probe", {"temperature": [(1000, 2.0)]},
                                                  request_id="reading").receipt
        snapshot = manager.core.wait(receipt, built=True)
        old = output_reference("temperature", "urn:first", "out")
        assert value(snapshot, old, 1000) == 1.0
        del snapshot

        calls = []
        digest = transforms._plan_id
        monkeypatch.setattr(transforms, "_plan_id", lambda plan: calls.append(plan) or digest(plan))
        report, = manager.transforms.apply([sensor("urn:second")], dry_run=True)["transforms"]
        assert len(calls) == 1
        raw = manager.core.engine.preview(calls[0])["instances"]
        assert len(report["instances"]) == len(raw) == 2
        items = {row["scope"]: row for row in report["instances"]}
        assert items["urn:first"]["outputs"] == {"out": old}
        assert items["urn:first"]["work"]["retract"] == raw["temperature", "urn:first"]["retract"] == [(1000, 1001)]
        assert items["urn:second"]["work"]["change"] == "new"
        assert "urn:first" in "\n".join(deployment_preview([report], verbose=True))
        assert manager.core.engine.snapshot().plan() == before


def test_cold_worker_loads_replacement_when_unrelated_import_disappears(tmp_path, monkeypatch):
    """An unchanged calculation still has to import its whole file at worker startup."""
    import subprocess
    import sys
    from acquirium.transforms import Transforms

    source = tmp_path / "sensors.py"
    body = """import acquirium as aq
class Cleaning(aq.Transform):
    def calculate(self, inputs, context):
        return {"out": 2.0}
"""
    source.write_text(body + "\nimport pytest\ndef unrelated():\n    return pytest.__version__\n")

    def sensor():
        return declare("clean", {"raw": stream_input("urn:raw")}, {"out": Output()},
                       captured(source, "Cleaning"))

    compiler = Transforms(None, None, None)
    original = sensor()
    function, wrappers, runtime, code, _ = compiler._function(original, None, None)
    previous = {"definition": {"function": function}, "annotations": {"runtime": runtime, "code": code}}
    assert "pytest" in original.function.dependencies and "pytest" not in runtime["distributions"]

    # An unrelated edit would normally preserve the old wrapper. The
    # original module still imports pytest on every fresh worker, though.
    source.write_text(body)
    current = sensor()
    kept = compiler._function(current, original, previous, redeploy=True)
    assert kept[0] == function and not kept[1]
    installed = function_runtime.metadata.version

    def upgraded(name):
        if name == "pytest":
            raise function_runtime.metadata.PackageNotFoundError(name)
        return "999" if name == "acquirium" else installed(name)

    monkeypatch.setattr(function_runtime.metadata, "version", upgraded)
    new, modules, _, fingerprint, bundle = compiler._function(current, original, previous, redeploy=True)
    assert new != function and bundle == current.function
    assert fingerprint["fingerprint"] == code["fingerprint"]
    worker = """import sys
sys.modules['pytest'] = None
exec(sys.stdin.buffer.read())
assert callable(__acquirium_calculate)
"""
    old = subprocess.run([sys.executable, "-c", worker], input=wrappers[0][-1], capture_output=True)
    assert old.returncode and b"pytest" in old.stderr
    subprocess.run([sys.executable, "-c", worker], input=modules[0][-1], check=True)

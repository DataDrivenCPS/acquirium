"""Recomputing a transform's history (``Server/recompute.py``): preview,
confirmation against the graph and plan, waiting, status by request ID,
and the CLI.

The transform here adds a shift it reads from a file when it runs, as code
changed outside the configuration would: the reason to recompute. A file,
because calculations run in worker processes.
"""
import importlib.util
import sys

import pytest
from requests import HTTPError

from acquirium.Client.client import (
    Recomputation, RecomputationFailed, RecomputationTimeout, RecomputePreviewStale,
    RecomputeSelectionMismatch, RecomputeTargetChanged,
)
from tests.epoch_helpers import epoch_server
from tests.plant import NTU, S223, TURBIDITY, Plant, install

HOUR = 3_600_000_000_000

CLASSES = '''import pathlib

import acquirium as aq

SHIFT = pathlib.Path({shift!r})
CALLS = pathlib.Path({calls!r})


class Shifted(aq.Transform):
    inputs = ("turbidity",)
    outputs = {{"mean": aq.Output()}}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        return {{"mean": inputs["turbidity"]["value"].mean() + float(SHIFT.read_text())}}


class Replaced(Shifted):
    """``Shifted`` over two-hour windows: another definition, to install
    under the same name."""

    window = aq.FixedBucket("2h")


class Doubled(aq.Transform):
    """Reads ``Shifted``'s mean an hour back too, and counts each window
    it evaluates in ``CALLS``, across the worker processes."""

    inputs = ("mean",)
    outputs = {{"double": aq.Output()}}
    window = aq.Rolling(lookback="1h", step="1h")

    def calculate(self, inputs, context):
        with CALLS.open("a") as calls:
            calls.write("doubled\\n")
        return {{"double": inputs["mean"]["value"].sum() * 2}}
'''


@pytest.fixture(scope="module")
def classes(tmp_path_factory):
    root = tmp_path_factory.mktemp("recompute-classes")
    shift = root / "shift.txt"
    shift.write_text("0")
    calls = root / "calls.txt"
    calls.write_text("")
    path = root / "recompute_classes.py"
    path.write_text(CLASSES.format(shift=str(shift), calls=str(calls)))
    spec = importlib.util.spec_from_file_location("recompute_classes", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["recompute_classes"] = module
    spec.loader.exec_module(module)
    module.shift = lambda value: shift.write_text(str(value))

    def calls_taken():
        """How many windows ``Doubled`` evaluated since the last call."""
        found = calls.read_text().split()
        calls.write_text("")
        return len(found)
    module.calls = calls_taken
    yield module
    sys.modules.pop("recompute_classes", None)


@pytest.fixture(scope="module")
def server(tmp_path_factory, classes):
    with epoch_server(tmp_path_factory.mktemp("recompute") / "data", read_batch_size=1) as opened:
        yield opened


@pytest.fixture
def system(server, classes):
    manager, http, client = server
    classes.shift(0)
    try:
        yield manager, client, classes
    finally:
        manager.apply_transforms([])


def deployed(manager, client, module, ns):
    """Two tanks with hourly readings at hours 0, 1 and 2, and ``Shifted``
    over them, built. Returns the plant, the transform's name and its two
    scopes."""
    plant = Plant(manager, client, ns, write=False)
    for name, base in (("t1", 1.0), ("t2", 5.0)):
        plant.write(name, [(hour * HOUR, base + hour) for hour in range(3)])
    name = f"{ns}-shifted"
    shifted = module.Shifted(name=name, for_each=plant.tanks(), inputs={"turbidity": plant.turbidity()})
    install(manager, shifted)
    manager.core.wait_for(manager.core.engine.status()["accepted"], built=True)
    return plant, name, [f"{plant.ns}tank1", f"{plant.ns}tank2"]


def means(plant, name, scope):
    from acquirium.transforms import output_reference
    return plant.values(output_reference(name, scope, "mean"))


def test_preview_changes_nothing_then_recompute_evaluates_the_ranges(system):
    manager, client, module = system
    plant, name, (tank1, tank2) = deployed(manager, client, module, "rc-one")
    assert means(plant, name, tank1) == [1.0, 2.0, 3.0]
    module.shift(10)
    before = (manager.graph_status()["source_version"], manager.transforms.plan_digest(),
              manager.core.engine.status()["accepted"])
    wanted = [(HOUR, 2 * HOUR)]

    with pytest.raises(ValueError, match="or ranges"):
        client.preview_recompute(name, start=0, ranges=wanted)
    preview = client.preview_recompute(name, scopes=[tank1], start=HOUR, end=2 * HOUR)
    assert f"Recompute {name}" in str(preview)

    assert (manager.graph_status()["source_version"], manager.transforms.plan_digest(),
            manager.core.engine.status()["accepted"]) == before
    (row,) = preview["instances"]
    assert (row["scope"], row["effective"], row["reevaluated"]) == (tank1, [[HOUR, 2 * HOUR]],
                                                                    [[HOUR, 2 * HOUR]])
    assert (row["windows"], row["skipped"], row["sequential"], row["output_rows"]) == (1, None, False, 1)
    assert preview["windows"] == 1
    assert set(preview["expect"]) == {"graph_revision", "plan", "targets", "selection"}
    assert set(preview["expect"]["targets"]) == {tank1}

    handle = preview.run()
    initial = repr(handle)
    status = handle.wait(timeout=30)
    assert handle.request_id in initial and repr(handle) == initial
    assert "at most 0 left" in repr(status)
    assert status["state"] == "complete"
    (one,) = status["instances"]
    assert (one["scope"], one["state"], one["completed"], one["remaining"]) == (
        tank1, "complete", [[HOUR, 2 * HOUR]], [])
    assert one["windows"] == {"evaluated": 1, "remaining": 0}
    # Only the requested window was evaluated with the new code.
    assert means(plant, name, tank1) == [1.0, 12.0, 3.0]
    assert means(plant, name, tank2) == [5.0, 6.0, 7.0]
    # Anyone can follow it by its ID.
    again = client.recomputation(handle.request_id)
    assert isinstance(again, Recomputation) and again.status()["sequence"] == status["sequence"]
    # The same ID is the same request.
    assert client.recompute(name, scopes=[tank1], ranges=wanted,
                            request_id=handle.request_id).status()["sequence"] == status["sequence"]


def test_preview_counts_downstream_work_apart_and_bounds_it(system):
    """A reader of the recomputed transform is previewed apart, as
    potential work over the windows that read the recomputed ones: an hour
    further, as it reads an hour back. With the same results it never
    runs; with new ones, what changes lies in the preview."""
    manager, client, module = system
    plant, name, (tank1, tank2) = deployed(manager, client, module, "rc-down")
    shifted = module.Shifted(name=name, for_each=plant.tanks(), inputs={"turbidity": plant.turbidity()})
    reader = module.Doubled(name="rc-down-doubled", for_each=plant.tanks(),
                            inputs={"mean": shifted.output("mean")})
    install(manager, shifted, reader)
    manager.core.wait_for(manager.core.engine.status()["accepted"], built=True)
    module.calls()
    wanted = [(0, HOUR)]
    # Historical builds can finish before the resulting file swaps.
    # Drain that independent upkeep before comparing every status field.
    manager.core.engine.flush()
    before = (manager.graph_status()["source_version"], manager.transforms.plan_digest(),
              manager.core.engine.status())

    preview = client.preview_recompute(name, scopes=[tank1], ranges=wanted)

    assert (manager.graph_status()["source_version"], manager.transforms.plan_digest(),
            manager.core.engine.status()) == before
    (row,) = preview["instances"]
    assert row["earliest"] == 0 and row["potential"]["windows"] == 0
    (down,) = preview["downstream"]
    assert (down["transform"], down["scope"]) == ("rc-down-doubled", tank1)
    assert down["via"] == [{"transform": name, "scope": tank1}]
    assert down["potential"]["anchors"] == [[0, 2 * HOUR]]
    assert (down["potential"]["windows"], down["potential"]["uncertain"]) == (2, False)
    assert set(down["outputs"]) == {"double"}
    assert (preview["windows"], preview["potential_windows"]) == (1, 2)

    # The same results: the reader is not evaluated at all.
    client.recompute(name, scopes=[tank1], ranges=wanted).wait(timeout=30)
    manager.core.wait_for(manager.core.engine.status()["accepted"], built=True)
    assert module.calls() == 0
    from acquirium.transforms import output_reference
    out = output_reference("rc-down-doubled", tank1, "double")
    old = plant.values(out)
    # New results: it is, in the windows previewed only.
    module.shift(10)
    client.recompute(name, scopes=[tank1], ranges=wanted).wait(timeout=30)
    manager.core.wait_for(manager.core.engine.status()["accepted"], built=True)
    assert 0 < module.calls() <= down["potential"]["windows"]
    new = plant.values(out)
    changed = [k for k, (a, b) in enumerate(zip(old, new)) if a != b]
    assert changed == [0, 1]


def test_all_scopes_and_all_history_by_default(system):
    manager, client, module = system
    plant, name, (tank1, tank2) = deployed(manager, client, module, "rc-all")
    module.shift(1)
    preview = client.preview_recompute(name)
    assert [row["scope"] for row in preview["instances"]] == [tank1, tank2]
    assert preview["windows"] == 6
    client.recompute(name).wait(timeout=30)
    assert means(plant, name, tank1) == [2.0, 3.0, 4.0]
    assert means(plant, name, tank2) == [6.0, 7.0, 8.0]


def more_tanks(client, plant, numbers, source):
    """Tanks ``tank<n>`` for each of ``numbers``, each with a turbidity
    property and a registered stream ``t<n>``, as the plant's own."""
    T = plant.ns
    client.insert_graph("\n".join(
        f"<{T}tank{n}> a <{T}Tank> ; <{S223}hasProperty> <{T}p{n}> ." for n in numbers), source_id=source)
    client.register_streams([
        dict(source_id=plant.source, stream_name=f"t{n}", property_uri=f"{T}p{n}", unit=NTU,
             quantity_kind=TURBIDITY) for n in numbers])


def test_a_preview_of_30_never_becomes_130(system):
    manager, client, module = system
    plant, name, _ = deployed(manager, client, module, "rc-grow")
    more_tanks(client, plant, range(3, 31), "rc-grow-30")
    manager.core.wait_for(manager.core.engine.status()["accepted"], built=True)
    preview = client.preview_recompute(name)
    assert len(preview["instances"]) == 30
    # A hundred tanks more: the same selection now names 130 instances.
    more_tanks(client, plant, range(31, 131), "rc-grow-130")
    accepted = manager.core.engine.status()["accepted"]
    with pytest.raises(RecomputePreviewStale) as stale:
        preview.run()
    assert manager.core.engine.status()["accepted"] == accepted
    fresh = stale.value.preview
    assert len(fresh["instances"]) == 130 and fresh["expect"] != preview["expect"]
    # Confirming the fresh preview admits the 130.
    status = client.recompute(name, expect=fresh["expect"]).status()
    assert len(status["instances"]) == 130


def test_a_replacement_under_the_same_name_is_refused(system):
    manager, client, module = system
    plant, name, (tank1, _) = deployed(manager, client, module, "rc-replaced")
    preview = client.preview_recompute(name, scopes=[tank1])
    # The transform is installed again under its name with a new window.
    install(manager, module.Replaced(name=name, for_each=plant.tanks(), inputs={"turbidity": plant.turbidity()}))
    accepted = manager.core.engine.status()["accepted"]
    with pytest.raises(RecomputeTargetChanged) as changed:
        client.recompute(name, scopes=[tank1], expect=preview["expect"])
    assert "replaced under the same name" in changed.value.detail
    assert manager.core.engine.status()["accepted"] == accepted
    # Removed altogether: refused the same way.
    manager.apply_transforms([])
    with pytest.raises(RecomputeTargetChanged) as removed:
        client.recompute(name, scopes=[tank1], expect=preview["expect"])
    assert "removed" in removed.value.detail
    # Installed again with the very definition previewed: the plan digest
    # is the original one, but the instance is a new one, and refused.
    install(manager, module.Shifted(name=name, for_each=plant.tanks(),
                                    inputs={"turbidity": plant.turbidity()}))
    original = client.preview_recompute(name, scopes=[tank1])
    manager.apply_transforms([])
    install(manager, module.Shifted(name=name, for_each=plant.tanks(),
                                    inputs={"turbidity": plant.turbidity()}))
    assert manager.transforms.plan_digest() == original["expect"]["plan"]
    before = manager.core.engine.status()["accepted"]
    with pytest.raises(RecomputeTargetChanged) as again:
        client.recompute(name, scopes=[tank1], expect=original["expect"])
    assert tank1 in again.value.detail
    assert manager.core.engine.status()["accepted"] == before
    # An unrelated graph change only asks for a fresh look.
    preview = client.preview_recompute(name, scopes=[tank1])
    client.insert_graph(f"<{plant.ns}elsewhere> a <{plant.ns}Pump> .", source_id="rc-replaced-other")
    with pytest.raises(RecomputePreviewStale):
        client.recompute(name, scopes=[tank1], expect=preview["expect"])


def test_a_confirmation_covers_only_its_selection(system):
    manager, client, module = system
    plant, name, (tank1, tank2) = deployed(manager, client, module, "rc-select")
    hour = [(HOUR, 2 * HOUR)]
    preview = client.preview_recompute(name, scopes=[tank1], ranges=hour)
    accepted = manager.core.engine.status()["accepted"]
    others = [
        dict(),                                          # every scope, all history
        dict(scopes=[tank1]),                            # all history
        dict(ranges=hour),                               # every scope
        dict(scopes=[tank2], ranges=hour),               # another scope
        dict(scopes=[tank1, tank2], ranges=hour),        # one scope more
        dict(scopes=[tank1], ranges=[(HOUR, 3 * HOUR)]),  # a wider range
        dict(scopes=[tank1], ranges=[(HOUR, 2 * HOUR), (5 * HOUR, 6 * HOUR)]),
    ]
    for other in others:
        with pytest.raises(RecomputeSelectionMismatch) as mismatch:
            client.recompute(name, expect=preview["expect"], **other)
        assert "nothing was recomputed" in mismatch.value.detail, other
    # Another transform with this preview's expect.
    with pytest.raises(RecomputeSelectionMismatch):
        client.recompute(f"{name}-other", scopes=[tank1], ranges=hour, expect=preview["expect"])
    assert manager.core.engine.status()["accepted"] == accepted
    assert means(plant, name, tank1) == [1.0, 2.0, 3.0]
    # The same selection written another way confirms: touching halves,
    # a repeated scope, ISO text.
    module.shift(10)
    same = client.recompute(name, scopes=[tank1, tank1],
                            ranges=[("1970-01-01T01:00:00Z", "1970-01-01T01:30:00Z"),
                                    (HOUR + 30 * 60 * 10**9, 2 * HOUR)],
                            expect=preview["expect"])
    assert same.wait(timeout=30)["state"] == "complete"
    assert means(plant, name, tank1) == [1.0, 12.0, 3.0]
    # Direct submission, without a preview, is resolved as it arrives.
    client.recompute(name).wait(timeout=30)
    assert means(plant, name, tank2) == [15.0, 16.0, 17.0]


def test_what_is_refused(system):
    manager, client, module = system
    plant, name, (tank1, _) = deployed(manager, client, module, "rc-refused")
    cases = [
        ("no-such-transform", None, None, "no installed instance"),
        (name, ["urn:nowhere"], None, "no instance for scope"),
        (name, [], None, "leave scopes out"),
        (name, None, [], "leave ranges out"),
        (name, None, [(2 * HOUR, HOUR)], "range"),
        (name, None, [(HOUR, HOUR)], "range"),
    ]
    for transform, scopes, ranges, message in cases:
        if ranges is not None:
            with pytest.raises(ValueError, match=message):
                client.recompute(transform, scopes=scopes, ranges=ranges)
        with pytest.raises(HTTPError) as refused:
            response = client.client._http.post(f"{client.client.base_url}/transforms/recompute",
                                                json=dict(name=transform, scopes=scopes, ranges=ranges))
            from acquirium.Client.client import _raise_for_status
            _raise_for_status(response)
        assert refused.value.response.status_code == 400
        assert message in refused.value.detail, refused.value.detail
    with pytest.raises(HTTPError) as missing:
        client.recomputation("never-sent")
    assert missing.value.response.status_code == 400


class _Fake:
    """A client whose status answers come from a list."""

    def __init__(self, *answers):
        self.answers = list(answers)

    def _recompute_status(self, request_id, wait=0, *, timeout=None):
        return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]


def _status(state, instance_state, done=1, wanted=2):
    return {"request_id": "r", "state": state, "instances": [{
        "transform": "t", "scope": "s", "state": instance_state,
        "windows": {"evaluated": done, "remaining": wanted - done},
    }]}


def test_wait_raises_with_the_request_and_its_progress():
    with pytest.raises(RecomputationTimeout) as timeout:
        Recomputation(_Fake(_status("pending", "pending")), "r").wait(timeout=0)
    assert timeout.value.request_id == "r"
    assert "1 windows evaluated, at most 1 left" in str(timeout.value)
    assert "continues" in str(timeout.value)
    with pytest.raises(RecomputationFailed) as failed:
        Recomputation(_Fake(_status("failed", "failed")), "r").wait(timeout=5)
    assert failed.value.request_id == "r" and "t/s" in str(failed.value)
    assert "retry" in str(failed.value)
    done = Recomputation(_Fake(_status("pending", "pending"), _status("complete", "complete", 2)), "r")
    assert done.wait(timeout=5)["state"] == "complete"


@pytest.mark.parametrize("options", [[], ["--json"]])
def test_cli_reports_admission_without_polling(monkeypatch, options):
    import json
    from unittest.mock import Mock
    from typer.testing import CliRunner
    from acquirium import cli

    client = Mock()
    client._submit_recompute.side_effect = lambda *args, request_id: dict(request_id=request_id, state="admitted")
    monkeypatch.setattr(cli, "_server_client", lambda *args: client)
    result = CliRunner().invoke(cli.app, ["transform", "recompute", "mean", "--yes", *options])
    assert result.exit_code == 0, result.output
    request_id = client._submit_recompute.call_args.kwargs["request_id"]
    assert request_id in result.stdout
    if options:
        assert json.loads(result.stdout)["state"] == "admitted"
    client._recompute_status.assert_not_called()


def test_cli_previews_confirms_waits_and_reports(system, monkeypatch):
    import json

    from typer.testing import CliRunner
    from acquirium import cli

    manager, client, module = system
    plant, name, (tank1, tank2) = deployed(manager, client, module, "rc-cli")
    monkeypatch.setattr(cli, "_server_client", lambda *args: client.client)
    module.shift(100)
    runner = CliRunner()
    start, end = "1970-01-01T01:00:00Z", "1970-01-01T02:00:00Z"

    dry = runner.invoke(cli.app, ["transform", "recompute", name, "--scope", tank1,
                                  "--range", start, end, "--dry-run"])
    assert dry.exit_code == 0, dry.output
    assert f"Recompute {name}" in dry.output
    assert f"{name}" in dry.output and "recomputed · ≤ 1 window ·" in dry.output
    declined = runner.invoke(cli.app, ["transform", "recompute", name, "--scope", tank1,
                                       "--range", start, end], input="n\n")
    assert declined.exit_code == 0 and "Nothing was recomputed." in declined.output
    assert means(plant, name, tank1) == [1.0, 2.0, 3.0]

    done = runner.invoke(cli.app, ["transform", "recompute", name, "--scope", tank1,
                                   "--range", start, end, "--yes", "--wait", "--json"])
    assert done.exit_code == 0, done.output
    # stdout alone: a log handler another test left on a closed stream can
    # write to stderr, which `output` mixes in.
    status = json.loads(done.stdout)
    assert status["state"] == "complete"
    assert means(plant, name, tank1) == [1.0, 102.0, 3.0]
    shown = runner.invoke(cli.app, ["transform", "recompute-status", status["request_id"]])
    assert shown.exit_code == 0, shown.output
    assert f"Recomputation {status['request_id']}: complete" in shown.output
    assert "1 window(s) evaluated" in shown.output
    bad = runner.invoke(cli.app, ["transform", "recompute", name, "--range", start])
    assert bad.exit_code == 2


def test_recompute_preview_rejects_a_plan_change_during_estimation(system, monkeypatch):
    """A preview cannot pair old target identities with a new window grid."""
    from acquirium.transforms import RevisionConflict

    manager, client, module = system
    plant, name, _ = deployed(manager, client, module, "estimate")
    replacement = module.Replaced(name=name, for_each=plant.tanks(), inputs={"turbidity": plant.turbidity()})
    engine = manager.core.engine

    class RacingEngine:
        def __getattr__(self, attr):
            return getattr(engine, attr)

        def preview_recompute(self, *args):
            install(manager, replacement)
            return engine.preview_recompute(*args)

    monkeypatch.setattr(manager.core, "engine", RacingEngine())
    with pytest.raises(RevisionConflict):
        manager.recomputations.preview(name)


def test_selection_and_request_identity_at_both_boundaries(system):
    manager, client, module = system
    _, name, (first, second) = deployed(manager, client, module, "retry")
    before = manager.core.engine.status()["accepted"]
    for method in (client.preview_recompute, client.recompute):
        with pytest.raises(ValueError, match="collection"):
            method(name, scopes=first)
    with pytest.raises(ValueError, match="request_id"):
        client.recompute(name, request_id="")
    response = client.client._http.post(f"{client.client.base_url}/transforms/recompute",
                                        json=dict(name=name, request_id=""))
    assert response.status_code == 400 and "request_id" in response.text
    assert manager.core.engine.status()["accepted"] == before
    preview = client.preview_recompute(name, scopes=iter([first]), ranges=iter([(-1, 0), (0, HOUR)]))
    job = preview.run(request_id="retry")
    assert job.wait(timeout=30)["state"] == "complete"
    with pytest.raises(HTTPError):
        client.recompute(name, scopes=[second], request_id="retry")
    assert client.recomputation("retry").status()["sequence"] == job.status()["sequence"]


def test_target_lookup_filters_unrelated_history_at_the_engine(system, monkeypatch):
    """Only the selected template's retained versions should cross into Python."""
    from unittest.mock import Mock

    manager, client, module = system
    plant, name, scopes = deployed(manager, client, module, "selected-history")
    item = module.Shifted(name=name, for_each=plant.tanks(), inputs={"turbidity": plant.turbidity()})
    for index in range(4):
        other = module.Shifted(name="other", for_each=plant.tanks(), inputs={"turbidity": plant.turbidity()},
                               parameters={"revision": index})
        install(manager, item, other)
    engine = manager.core.engine
    snapshot = engine.snapshot()
    assert len(snapshot.plan_versions()["instances"]) > len(scopes)
    proxy = Mock(wraps=engine)
    pinned = Mock(wraps=snapshot)
    proxy.snapshot.return_value = pinned
    monkeypatch.setattr(manager.core, "engine", proxy)
    assert set(manager.recomputations._targets(name, scopes)) == set(scopes)
    pinned.plan_versions.assert_called_once_with(template=name)


def test_failed_recomputation_can_be_reattached_and_retried_after_restart(tmp_path, classes):
    data = tmp_path / "data"
    classes.shift(0)
    with epoch_server(data) as (manager, _, client):
        _, name, (scope, _) = deployed(manager, client, classes, "rc-restart")
        classes.shift("invalid")
        handle = client.recompute(name, scopes=[scope], request_id="repair-restart")
        with pytest.raises(RecomputationFailed) as failed:
            handle.wait(timeout=30)
        sequence = failed.value.status["sequence"]

    classes.shift(2)
    with epoch_server(data) as (_, _, client):
        resumed = client.recomputation("repair-restart")
        assert resumed.status()["sequence"] == sequence
        client.retry_engine()
        assert resumed.wait(timeout=30)["state"] == "complete"


def test_retire_and_rebind_one_scope_during_paused_recomputation(system):
    """The old request cannot cross a deletion into a replacement binding."""
    manager, client, module = system
    plant, name, (first, second) = deployed(manager, client, module, "pause-delete")
    module.shift(10)
    client.pause(name, wait=True)
    request = client.recompute(name)
    manager.core.wait_for(manager.core.engine.status()["accepted"])
    assert [row["state"] for row in request.status()["instances"]] == ["paused", "paused"]

    target = dict(source_id=plant.source, stream_name="t1")
    assert client.delete_stream(**target)["status"] == "deleted"
    manager.transforms.catch_up()
    manager.core.wait_for(manager.core.engine.status()["accepted"])
    assert [row["state"] for row in request.status()["instances"]] == ["superseded", "paused"]
    client.register_streams([dict(**target, property_uri=f"{plant.ns}p1", unit=NTU, quantity_kind=TURBIDITY)])
    plant.write("t1", [(0, 99.0)])
    plant.write("t2", [(HOUR, 12.0)])
    assert means(plant, name, second) == [5.0, 6.0, 7.0]

    client.resume(name)
    finished = request.wait(timeout=30)["instances"]
    assert [(row["scope"], row["state"], row["windows"]["evaluated"]) for row in finished] == [
        (first, "superseded", 0), (second, "complete", 3)]
    manager.core.wait_for(manager.core.engine.status()["accepted"], built=True)
    assert means(plant, name, first) == [109.0]
    assert means(plant, name, second) == [15.0, 22.0, 17.0]

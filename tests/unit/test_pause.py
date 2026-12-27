"""Pausing and resuming a transform (``Server/pause.py``): nothing of a
paused transform is evaluated while writes go on, its readers wait behind
it, the pause survives reloads, redefinitions and restarts, removal ends
it, and a resume catches up to what a fresh build would hold.

The transforms here append a line to a file each time they evaluate a
window, so a test counts executions across the worker processes.
"""
import importlib.util
import sys

import pytest
from requests import HTTPError

from tests.epoch_helpers import epoch_server
from tests.unit.test_stream_deletion import Plant, install

HOUR = 3_600_000_000_000

CLASSES = '''import pathlib

import acquirium as aq

CALLS = pathlib.Path({calls!r})


def _count(name):
    with CALLS.open("a") as calls:
        calls.write(name + "\\n")


class Counted(aq.Transform):
    inputs = ("turbidity",)
    outputs = {{"mean": aq.Output()}}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        _count("counted")
        return {{"mean": inputs["turbidity"]["value"].mean()}}


class Wider(Counted):
    """``Counted`` over two-hour windows: a redefinition."""

    window = aq.FixedBucket("2h")


class Doubled(aq.Transform):
    inputs = ("mean",)
    outputs = {{"double": aq.Output()}}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        _count("doubled")
        return {{"double": inputs["mean"]["value"].mean() * 2}}
'''


@pytest.fixture(scope="module")
def classes(tmp_path_factory):
    root = tmp_path_factory.mktemp("pause-classes")
    calls = root / "calls.txt"
    calls.write_text("")
    path = root / "pause_classes.py"
    path.write_text(CLASSES.format(calls=str(calls)))
    spec = importlib.util.spec_from_file_location("pause_classes", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["pause_classes"] = module
    spec.loader.exec_module(module)

    def take():
        """The evaluations since the last call, by transform."""
        lines = calls.read_text().split()
        calls.write_text("")
        return {name: lines.count(name) for name in ("counted", "doubled")}
    module.take = take
    yield module
    sys.modules.pop("pause_classes", None)


@pytest.fixture(scope="module")
def server(tmp_path_factory, classes):
    with epoch_server(tmp_path_factory.mktemp("pause") / "data", read_batch_size=1) as opened:
        yield opened


@pytest.fixture
def system(server, classes):
    manager, http, client = server
    try:
        yield manager, client, classes
    finally:
        for name in list(manager.core.engine.pauses()):
            manager.pauses.resume(name)
        manager.apply_transforms([])


def built(manager):
    manager.core.wait_for(manager.core.engine.status()["accepted"], built=True)


def deployed(manager, client, module, ns, hours=3):
    """Two tanks with hourly readings, ``Counted`` over them and ``Doubled``
    reading it, built. Returns the plant and both transforms."""
    plant = Plant(manager, client, ns, write=False)
    for name, base in (("t1", 1.0), ("t2", 5.0)):
        plant.write(name, [(hour * HOUR, base + hour) for hour in range(hours)])
    counted = module.Counted(name=f"{ns}-counted", for_each=plant.tanks(),
                             inputs={"turbidity": plant.turbidity()})
    doubled = module.Doubled(name=f"{ns}-doubled", for_each=plant.tanks(),
                             inputs={"mean": counted.output("mean")})
    install(manager, counted, doubled)
    built(manager)
    module.take()
    return plant, counted, doubled


def outputs(plant, counted, doubled):
    from acquirium.transforms import output_reference
    found = {}
    for scope in (f"{plant.ns}tank1", f"{plant.ns}tank2"):
        found[scope] = (plant.values(output_reference(counted.name, scope, "mean")),
                        plant.values(output_reference(doubled.name, scope, "double")))
    return found


def by_name(client):
    return {name: client.inspect_transform(name)["transform"] for name in client.list_transforms()}


def test_a_paused_transform_waits_and_resume_catches_up(system):
    manager, client, module = system
    plant, counted, doubled = deployed(manager, client, module, "pz-one")
    before = outputs(plant, counted, doubled)

    status = client.pause(counted.name, wait=True)
    assert (status["transform"], status["state"]) == (counted.name, "paused")
    assert isinstance(status["since"], int)
    # A correction far back, new hours, and a correction reversed.
    plant.write("t1", [(0, 10.0)])
    plant.write("t1", [(3 * HOUR, 4.0), (4 * HOUR, 5.0)])
    plant.write("t2", [(HOUR, 99.0)])
    plant.write("t2", [(HOUR, 6.0)])
    manager.core.wait_for(manager.core.engine.status()["accepted"])
    assert module.take() == {"counted": 0, "doubled": 0}
    assert outputs(plant, counted, doubled) == before
    # Writes were accepted.
    assert plant.values(plant.ref("t1")) == [10.0, 2.0, 3.0, 4.0, 5.0]

    listed = by_name(client)
    assert listed[counted.name]["status"] == "paused"
    assert listed[counted.name]["paused"] == {"state": "paused", "since": status["since"]}
    assert {i["status"] for i in listed[counted.name]["instances"]} == {"paused"}
    # The reader is held by a pause, not by a failure.
    reader = listed[doubled.name]
    assert reader["paused_upstream"] == [counted.name] and reader["error"] is None
    held = [i for i in reader["instances"] if i.get("paused_upstream")]
    assert held and all(i["paused_upstream"] == [counted.name] for i in held)

    resumed = client.resume(counted.name)
    assert resumed["state"] == "running"
    built(manager)
    after = outputs(plant, counted, doubled)
    tank1, tank2 = f"{plant.ns}tank1", f"{plant.ns}tank2"
    assert after[tank1] == ([10.0, 2.0, 3.0, 4.0, 5.0], [20.0, 4.0, 6.0, 8.0, 10.0])
    assert after[tank2] == before[tank2]
    # tank1: hour 0 and the two new hours, each once; tank2's reversed
    # correction once, and its reader not at all, since the mean came back
    # the same.
    assert module.take() == {"counted": 4, "doubled": 3}
    assert by_name(client)[counted.name]["status"] == "active"
    assert by_name(client)[doubled.name]["paused_upstream"] == []


def test_a_pause_reaches_the_build_an_install_is_waiting_for(system):
    """An install holds the transforms lock while it waits for its build,
    and a pause sent meanwhile must not wait behind it: Escapement's
    admission, not the lock, checks the name."""
    import threading

    manager, client, module = system
    plant, counted, doubled = deployed(manager, client, module, "pz-held")
    done = []
    with manager.transforms.lock:
        sender = threading.Thread(target=lambda: done.append(manager.pauses.pause(counted.name)))
        sender.start()
        sender.join(timeout=20)
        assert done and done[0]["state"] in ("pausing", "paused"), "the pause waited for the lock"
    with pytest.raises(LookupError, match="unknown transform"):
        manager.pauses.pause("pz-held-nothing")


def test_pause_is_idempotent_and_refuses_unknown_names(system):
    manager, client, module = system
    plant, counted, doubled = deployed(manager, client, module, "pz-idem")
    with pytest.raises(HTTPError) as unknown:
        client.pause("pz-nothing")
    assert unknown.value.response.status_code == 404
    for operation in (client.resume, client.client.pause_status):
        with pytest.raises(HTTPError) as missing:
            operation("pz-nothing")
        assert missing.value.response.status_code == 404
    assert client.resume(counted.name)["state"] == "running"
    first = client.pause(counted.name, wait=True)
    again = client.pause(counted.name, wait=5)
    assert again == first
    assert client.client.pause_status(counted.name) == first
    assert client.resume(counted.name)["state"] == "running"
    assert client.resume(counted.name)["state"] == "running"


def test_reloads_and_redefinitions_keep_the_pause_and_removal_ends_it(system):
    manager, client, module = system
    plant, counted, doubled = deployed(manager, client, module, "pz-plan")
    since = client.pause(counted.name, wait=True)["since"]
    # Reinstalled unchanged, then redefined over two-hour windows.
    install(manager, counted, doubled)
    wider = module.Wider(name=counted.name, for_each=plant.tanks(),
                         inputs={"turbidity": plant.turbidity()})
    install(manager, wider, doubled)
    plant.write("t1", [(5 * HOUR, 1.0)])
    manager.core.wait_for(manager.core.engine.status()["accepted"])
    assert client.client.pause_status(counted.name) == {
        "transform": counted.name, "state": "paused", "since": since}
    assert module.take()["counted"] == 0
    # Removed: the pause ends; installed again under the name, it runs.
    install(manager, doubled.__class__(name=doubled.name, for_each=plant.tanks(),
                                       inputs={"mean": plant.turbidity()}))
    assert manager.core.engine.pauses() == {}
    install(manager, counted, doubled)
    built(manager)
    assert client.client.pause_status(counted.name)["state"] == "running"
    assert module.take()["counted"] > 0


def test_a_pause_survives_a_restart(tmp_path, classes):
    module = classes
    data = tmp_path / "data"
    with epoch_server(data) as (manager, http, client):
        plant, counted, doubled = deployed(manager, client, module, "pz-restart")
        since = client.pause(counted.name, wait=True)["since"]
        before = outputs(plant, counted, doubled)
    with epoch_server(data) as (manager, http, client):
        assert manager.core.engine.pauses()[counted.name]["since"] == since
        assert by_name(client)[counted.name]["status"] == "paused"
        plant = Plant.__new__(Plant)
        plant.manager, plant.client = manager, client
        plant.ns, plant.source = "urn:pz-restart#", "pz-restart-source"
        plant.write("t1", [(3 * HOUR, 4.0)])
        manager.core.wait_for(manager.core.engine.status()["accepted"])
        assert module.take() == {"counted": 0, "doubled": 0}
        assert outputs(plant, counted, doubled) == before
        client.resume(counted.name)
        built(manager)
        assert module.take() == {"counted": 1, "doubled": 1}
        manager.apply_transforms([])


def test_cli_pauses_lists_and_resumes(system, monkeypatch):
    import json

    from typer.testing import CliRunner
    from acquirium import cli

    manager, client, module = system
    plant, counted, doubled = deployed(manager, client, module, "pz-cli")
    monkeypatch.setattr(cli, "_server_client", lambda *args: client.client)
    runner = CliRunner()

    paused = runner.invoke(cli.app, ["transform", "pause", counted.name, "--wait", "--json"])
    assert paused.exit_code == 0, paused.output
    assert json.loads(paused.stdout)["state"] == "paused"
    plant.write("t1", [(0, 9.0)])
    manager.core.wait_for(manager.core.engine.status()["accepted"])
    listed = runner.invoke(cli.app, ["transform", "list"])
    assert listed.exit_code == 0, listed.output
    assert f"{counted.name}  paused" in listed.output and "Paused since epoch" in listed.output
    assert f"Waiting on paused: {counted.name}" in listed.output
    unknown = runner.invoke(cli.app, ["transform", "pause", "pz-nothing"])
    assert unknown.exit_code == 1 and "Unknown transform" in unknown.output
    resumed = runner.invoke(cli.app, ["transform", "resume", counted.name])
    assert resumed.exit_code == 0 and f"{counted.name}: running" in resumed.output


def test_interrupted_pause_does_not_claim_success(monkeypatch):
    from unittest.mock import Mock
    from typer.testing import CliRunner
    from acquirium import cli

    client = Mock()
    client.pause.side_effect = KeyboardInterrupt
    monkeypatch.setattr(cli, "_server_client", lambda *args: client)
    result = CliRunner().invoke(cli.app, ["transform", "pause", "score", "--wait", "--json"])
    assert result.exit_code == 130
    assert not result.stdout
    assert "Pause unconfirmed" in result.stderr and "transform list" in result.stderr
    client.pause.assert_called_once_with("score", wait=True)


def test_the_watch_view_marks_paused_transforms_and_what_waits_on_them():
    from acquirium.views import Progress, transform_status

    transforms = [
        {"name": "up", "paused": {"state": "paused", "since": 7}, "error": None, "instances": [
            {"scope": "s", "status": "paused", "failure": {"reason": "paused", "frontier": 0}}]},
        {"name": "down", "paused": None, "error": None, "instances": [
            {"scope": "s", "status": "stale", "paused_upstream": ["up"],
             "failure": {"reason": "held", "frontier": 0, "by": [["up", "s"]]}}]},
    ]
    frame = "\n".join(transform_status(transforms, Progress(), 0.0))
    assert "up is paused since epoch 7" in frame
    assert "waits on up / s (paused)" in frame
    assert "1 paused" in frame


@pytest.mark.parametrize("invalid", [-1, float("nan"), float("inf")])
def test_invalid_wait_never_submits_a_pause(invalid):
    from acquirium.Client.client import AcquiriumClient

    with pytest.raises(ValueError, match="finite and nonnegative"):
        AcquiriumClient().pause("mean", wait=invalid)

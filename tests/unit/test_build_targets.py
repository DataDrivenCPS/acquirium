"""Barrier identity and elapsed budgets across successive observations."""
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Event, Thread
import time
from unittest.mock import Mock

import pytest
import requests

from acquirium.Client.client import AcquiriumClient, Recomputation, RecomputationTimeout
from acquirium.Client.observations import Deployment
from acquirium.Server.catchup import adoption, progress
from acquirium import cli
from typer.testing import CliRunner
import json


def test_disjoint_scopes_survive_but_reader_or_source_replacement_invalidates():
    plan = dict(templates=[dict(id=t, definition=t) for t in ("clean", "alarm")],
                bindings=[dict(template="alarm", instance=k, stream=k) for k in ("east", "west")])
    rows = {(t, k): dict(outputs={"value": k if t == "clean" else "alarm-" + k})
            for t in ("clean", "alarm") for k in ("east", "west")}

    def install(previous, instances, candidate=plan):
        """Adopt the new rows as Transforms does at publication."""
        return dict(adoption(previous, candidate, instances), instances=instances, plan=candidate)

    initial = install({}, rows)
    east = {**rows, ("clean", "east"): dict(rows["clean", "east"], active_from=10)}
    one = install(initial, east)
    target = one["generations"]
    both = {**east, ("clean", "west"): dict(rows["clean", "west"], active_until=50)}
    two = install(one, both)
    snap = Mock(epoch=11, evaluated=10)
    snap.behind.return_value = {("alarm", "east"): dict(reason="held", reflects=8),
                                ("clean", "west"): dict(reason="failed", reflects=7)}
    assert progress(snap, two, 9, target)["state"] == "building"
    del snap.behind.return_value["alarm", "east"]
    assert progress(snap, two, 9, target)["state"] == "caught_up"
    assert progress(snap, two, 9, target, single=True)["state"] == "superseded"
    meta = {**both, ("clean", "east"): dict(both["clean", "east"], annotations="new")}
    annotated = install(two, meta, dict(plan, templates=[dict(t, annotations="v") for t in plan["templates"]]))
    assert progress(snap, annotated, 9, target)["state"] == "caught_up"
    rebound = dict(plan, bindings=[dict(plan["bindings"][0], stream="west"), plan["bindings"][1]])
    reader = install(two, both, rebound)
    assert progress(snap, reader, 9, target)["state"] == "superseded"
    assert progress(snap, install(reader, both), 9, target)["state"] == "superseded"
    dropped = install(two, {k: v for k, v in both.items() if k[1] != "east"})
    assert progress(snap, install(dropped, both), 9, target)["state"] == "superseded"
    assert progress(snap, install(two, rows), 9, {"alarm": target["alarm"]})["state"] == "superseded"


def report(client):
    return Deployment(client, dict(transforms=dict(added=["mean"], removed=[], epoch=5,
        generations={"mean": "g"}, transforms=[dict(name="mean", generation="g", epoch=5)])))


@pytest.mark.parametrize("method", ["deployment", "transform", "recompute"])
def test_late_success_never_satisfies_a_deadline(monkeypatch, method):
    client = AcquiriumClient()
    client._http.close()
    client._http = Mock()
    now = [0.]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    def late(*args, **kwargs):
        now[0] += 5
        response = Mock(status_code=200)
        response.json.return_value = dict(state="complete" if method == "recompute" else "caught_up", instances=[])
        return response
    call = client._http.get if method == "recompute" else client._http.post
    call.side_effect = late
    deployment = report(client)
    item = {"deployment": deployment, "transform": deployment.transforms["mean"],
            "recompute": Recomputation(client, "r")}[method]
    with pytest.raises(RecomputationTimeout if method == "recompute" else TimeoutError):
        item.wait(timeout=1)
    assert call.call_args.kwargs["timeout"] <= 1
    for bad in (-1, float("inf"), float("nan")):
        with pytest.raises(ValueError):
            item.wait(timeout=bad)
    expected = "complete" if method == "recompute" else "caught_up"
    assert item.wait(timeout=5)["state"] == expected
    assert item.wait(timeout=None)["state"] == expected


def test_wait_budget_shrinks_and_transport_failures_remain_distinct(monkeypatch):
    client = Mock()
    deployment = report(client)
    now = [0.]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    monkeypatch.setattr(time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))
    client.build_progress.side_effect = [dict(state="building"), dict(state="building")]
    with pytest.raises(TimeoutError):
        deployment.wait(timeout=1, interval=.75)
    assert now == [1.]
    assert [c.kwargs["timeout"] for c in client.build_progress.call_args_list] == [1, .25]
    client.build_progress.side_effect = requests.ConnectionError("offline")
    with pytest.raises(requests.ConnectionError):
        deployment.wait(timeout=1)


def test_http_wait_does_not_accept_a_slow_first_reply():
    release = Event()
    class Slow(BaseHTTPRequestHandler):
        def do_POST(self):
            release.wait(2)
            self.send_response(200)
            self.end_headers()
            try:
                self.wfile.write(b'{"state":"caught_up"}')
            except OSError:
                pass

    with HTTPServer(("127.0.0.1", 0), Slow) as server:
        worker = Thread(target=server.handle_request)
        worker.start()
        client = AcquiriumClient(server_port=server.server_port)
        try:
            with pytest.raises(TimeoutError):
                report(client).wait(timeout=.15)
        finally:
            release.set()
            client._http.close()
            worker.join()

def test_fixed_barrier_ignores_unrelated_builds_and_newer_inputs():
    # Two independent chains use the same templates at different scopes.
    plan = dict(templates=[dict(id=t, definition=t) for t in ("mean", "alarm")],
                bindings=[dict(template="alarm", instance=k, stream=k) for k in ("a", "b")])
    rows = {(t, k): dict(outputs={"value": k if t == "mean" else "alarm-" + k})
            for t in ("mean", "alarm") for k in ("a", "b")}
    initial = dict(adoption({}, plan, rows), instances=rows, plan=plan)
    changed = {**rows, ("mean", "a"): dict(rows["mean", "a"], active_from=10)}
    state = adoption(initial, plan, changed)
    assert state["scopes"] == {"mean": {"a"}, "alarm": {"a"}}
    target = state["generations"]
    snapshot = Mock(epoch=14, evaluated=9)
    assert progress(snapshot, state, 10, target)["state"] == "evaluating"
    snapshot.evaluated = 12
    snapshot.behind.return_value = {
        ("mean", "b"): dict(reason="backfilling", reflects=1),
        ("mean", "a"): dict(reason="paused", reflects=9),
        ("alarm", "a"): dict(reason="held", reflects=9, by=[("mean", "a")]),
    }
    result = progress(snapshot, state, 10, target)
    assert result["state"] == "blocked" and result["remaining"] == {"paused": 1, "held": 1}
    del snapshot.behind.return_value["mean", "a"]
    assert progress(snapshot, state, 10, target)["state"] == "building"
    snapshot.behind.return_value["alarm", "a"]["reflects"] = 10
    assert progress(snapshot, state, 10, target)["state"] == "caught_up"
    assert progress(snapshot, initial, 10, target)["state"] == "superseded"


def test_reload_cli_waits_only_when_requested_and_preserves_admission(monkeypatch):
    client = Mock()
    monkeypatch.setattr(cli, "_server_client", lambda *args: client)
    run = CliRunner()
    for options in (["--timeout", "1"], ["--wait", "--dry-run"], ["--wait", "--timeout", "inf"]):
        assert run.invoke(cli.app, ["reload", *options]).exit_code == 2
    client.reload.assert_not_called()

    plan = dict(added=["mean"], removed=[], changed=[], unchanged=[], transforms=[],
                epoch=8, generations={"mean": "installed"})
    client.reload.return_value = dict(transforms=plan, actors={})
    result = run.invoke(cli.app, ["reload"])
    assert result.exit_code == 0 and "Installed at epoch 8" in result.output
    client.build_progress.assert_not_called()

    client.build_progress.return_value = {"state": "building"}
    result = run.invoke(cli.app, ["reload", "--wait", "--timeout", "0", "--json"])
    assert result.exit_code == 1 and json.loads(result.stdout)["catch_up"]["state"] == "timeout"
    client.build_progress.assert_called_once_with(8, {"mean": "installed"})

    client.build_progress.return_value = {"state": "caught_up"}
    result = run.invoke(cli.app, ["reload", "--wait"])
    assert result.exit_code == 0 and "caught up" in result.output

    # Publication alone cannot reconcile the new actors.
    receipt = dict(sequence=12)
    client.reload.return_value = dict(receipt=receipt, actors=dict(pending=True),
                                      transforms=dict(added=[], removed=[], transforms=[]))
    client.engine_status.return_value = {"applied": 12}
    pending = run.invoke(cli.app, ["reload", "--wait", "--json"])
    assert pending.exit_code == 1
    assert json.loads(pending.stdout)["catch_up"] == dict(state="admitted", receipt=receipt,
                                                         published=True, retry_reload=True)


def test_failed_actor_keeps_cli_failure_even_after_transform_completion(monkeypatch):
    """A successful build observation does not erase a failed process launch."""
    client = Mock()
    client.reload.return_value = dict(ok=False, transforms=dict(added=[], removed=[], epoch=5, transforms=[]),
                                      actors=dict(failed={"probe": "offline"}))
    client.build_progress.return_value = {"state": "caught_up"}
    monkeypatch.setattr(cli, "_server_client", lambda *args: client)
    result = CliRunner().invoke(cli.app, ["reload", "--wait", "--json"])
    assert result.exit_code == 1
    report = json.loads(result.stdout)
    assert report["actors"]["failed"] == {"probe": "offline"}
    assert report["catch_up"] == {"state": "caught_up"}

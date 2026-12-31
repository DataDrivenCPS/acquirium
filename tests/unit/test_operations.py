"""Operational observations on a disposable local deployment."""
from datetime import datetime, timedelta, timezone
import json
from unittest.mock import Mock

import pytest
import requests
from typer.testing import CliRunner

from acquirium import cli
from acquirium.internals.versions import package_version
from acquirium.operations import health, observe, status
from tests.epoch_helpers import epoch_server


@pytest.fixture
def client(monkeypatch):
    client = Mock(base_url="http://localhost")
    client._http.get.return_value.status_code = 200
    monkeypatch.setattr(cli, "_server_client", lambda *args: client)
    return client


@pytest.mark.parametrize("component, malformed", [
    ("drivers", [None]),
    ("actors", dict(running=[], stopped=["pump"], failed=["pump"], failures={"pump": None})),
])
def test_bad_component_preserves_engine_fault(client, component, malformed):
    sample = observe({component: lambda: malformed, "engine": lambda: {"fault": "disk error"}})
    assert component in sample["unavailable"]
    assert [error["code"] for error in sample["errors"]] == ["fault"]

    # The client also tolerates malformed sections in a partial sample.
    client._http.get.return_value.json.return_value = dict(
        sample, drivers=[{}], transforms=[{}], resources={"live_workers": None}, memory={"server": {}, "descendants": []},
        actors={"failed": [], "running": 1, "stopped": []})
    partial = status(client, verbose=True)
    assert {"drivers", "actors", "memory", "resources", "transforms"} <= partial.unavailable.keys()
    assert partial.exit_code(True) == 3
    assert "disk error" in repr(partial)


@pytest.mark.parametrize("failed,check,code", [(0, True, 0), (2, False, 0), (2, True, 1)])
def test_check_reports_faults_without_treating_progress_as_failure(client, failed, check, code):
    counts = dict(failed=failed, backfilling=40, paused=2)
    report = observe(dict(engine=lambda: dict(pending=1, evaluated=4, eligible=5), uptime=lambda: 1,
                          startup=dict,
                          drivers=lambda: [dict(name="meter", status="running", unit_warnings=1)],
                          actors=lambda: dict(running=[], failed=[], stopped=[]),
                          transforms=lambda: [dict(name="mean", instances=42 + failed, instance_statuses=counts,
                                                                 paused={"state": "paused", "since": 1})]))
    assert health(report) == ("errors" if failed else "warnings")
    # A stale shortcut must never override the authoritative issue list.
    client._http.get.return_value.json.return_value = dict(report, errors=[] if failed else [{"stale": True}])
    result = CliRunner().invoke(cli.app, ["status", "--json"] + (["--check"] if check else []))
    assert result.exit_code == code
    output = json.loads(result.stdout)
    assert output["errors"] == report["errors"]
    assert {i["severity"] for i in output["issues"]} == (
        {"info", "warning"} | ({"error"} if failed else set()))
    client._http.get.assert_called_once()
    client._http.close.assert_called_once()


def test_files_the_server_refused_are_a_warning():
    report = observe(dict(engine=dict, uptime=lambda: 1, startup=dict, transforms=list,
                          drivers=lambda: [dict(name="plant", status="running", refused_files=2)],
                          actors=lambda: dict(running=[], failed=[], stopped=[])))
    issue, = [issue for issue in report["issues"] if issue["component"] == "driver"]
    assert (issue["severity"], issue["name"]) == ("warning", "plant")
    assert "2 file(s) refused" in issue["message"]


def test_unreachable_and_invalid_viewer_options(client):
    client._http.get.side_effect = requests.ConnectionError("offline")
    run = CliRunner()
    for options in (["-n", "1"], ["--watch", "-n", "nan"], ["--watch", "-n", "0"]):
        assert run.invoke(cli.app, ["status", *options]).exit_code == 2
    client._http.get.assert_not_called()
    result = run.invoke(cli.app, ["status", "--check", "--json"])
    assert result.exit_code == 3
    assert not json.loads(result.stdout)["reachable"]


def test_status_watch_stops_before_the_next_read(client, monkeypatch):
    client._http.get.side_effect = requests.ConnectionError("offline")
    delay = Mock(side_effect=KeyboardInterrupt)
    monkeypatch.setattr("time.sleep", delay)
    result = CliRunner().invoke(cli.app, ["status", "--verbose", "--watch", "-n", ".25"])
    assert result.exit_code == 0
    assert "Refreshing every 0.25s" in result.stdout
    assert "Client   Acquirium" in result.stdout
    delay.assert_called_once_with(.25)
    client._http.get.assert_called_once()
    client._http.close.assert_called_once()


def test_freshness_tracks_stored_event_time_and_preserves_earlier_observations(tmp_path):
    with epoch_server(tmp_path) as (_, _, client):
        # This fixture has no driver or actor supervisor. The engine is still readable.
        partial = client.status()
        assert partial.engine and partial.exit_code(True) == 3 and "drivers" in partial.unavailable
        client.register_streams([dict(source_id="probe", stream_name=name, value_kind="numeric")
                                 for name in ("level", "quiet")])
        level, quiet = (client.stream("probe", name) for name in ("level", "quiet"))
        assert quiet.age() is None
        old = datetime(2001, 1, 1, tzinfo=timezone.utc)
        future = datetime.now(timezone.utc) + timedelta(days=2)
        client.insert_timeseries("probe", "level", [(old, 10.), (future, 11.)])
        from dataclasses import replace
        pending = replace(level, _after=client.status().engine["accepted"])
        assert pending.latest_timestamp() == future
        batch = client.freshness([level, quiet])
        assert batch[str(level)].observed_at == batch[str(quiet)].observed_at
        assert batch[str(level)].age < timedelta(0)
        client.insert_timeseries("probe", "level", [(future, 12.)])
        assert level.latest_timestamp(view="raw") == future
        client.delete_timeseries("probe", "level", [future])
        assert level.latest_timestamp() == old
        assert batch[str(level)].latest == future


def test_history_page_before_reading_retention_keeps_its_boundary():
    from acquirium.Server.observations import records

    engine = Mock()
    engine.status.return_value = dict(published=120, retention=100)
    engine.snapshot.return_value.plan_versions.return_value = {
        "templates": [dict(since=1, until=4, definition="a"), dict(since=5, until=None, definition="b")]
    }
    first = records(engine, "mean", "history", 0, 4, None)
    engine.snapshot.return_value.plan_versions.assert_called_once_with(0, template="mean", through=4)
    assert first["through"] == 4
    assert [e["action"] for e in first["events"]] == ["installed", "removed"]


def test_partial_engine_response_keeps_other_fields_and_reports_missing_counters(client):
    client._http.get.return_value.json.return_value = dict(
        reachable=True, observed_at="2026-12-21", engine=dict(pending=3), drivers=[], unavailable={}, issues=[], errors=[])
    result = CliRunner().invoke(cli.app, ["status", "--check"])
    assert result.exit_code == 3
    assert "Drivers   0" in result.output and "missing evaluated, eligible" in result.output


def test_reload_empty_message_depends_on_all_preview_sections(client):
    preview = dict(transforms={"transforms": []}, actors={})
    client.reload.return_value = preview

    def render():
        result = CliRunner().invoke(cli.app, ["reload", "--dry-run"])
        assert result.exit_code == 0
        return result.output

    assert render().strip() == "Nothing would change."
    preview["actors"]["restarted"] = ["meter"]
    restart = render()
    assert "restarted: actor meter" in restart and "Nothing would change." not in restart
    preview["actors"].clear()
    preview["conflicts"] = [dict(kind="transform", name="mean", installed="old", proposed="new")]
    conflict = render()
    assert "Declaration conflicts" in conflict and "Nothing would change." not in conflict


def test_version_without_server(client):
    result = CliRunner().invoke(cli.app, ["--version", "--help"])
    assert result.exit_code == 0
    assert result.output.startswith(f"acquirium {package_version('acquirium')} (escapement-db ")
    assert "Python" in result.output
    client._http.get.assert_not_called()


def test_verbose_status(ac):
    assert {"memory", "client", "server", "resources"}.isdisjoint(ac.status())
    sample = ac.status(verbose=True)
    assert sample.server == sample.client
    assert sample.server["acquirium"] == package_version("acquirium")
    assert sample.server["escapement"] == package_version("escapement-db")
    assert isinstance(sample.engine["layout"], int)
    assert sample.resources["live_workers"]["value"] > 0
    assert {"evaluation_row_budget", "epoch_requests"}.isdisjoint(sample.resources)
    assert sample.startup["installed"] is True
    assert isinstance(sample.transforms, list) and isinstance(sample.drivers, list)
    assert "Server PID" in repr(sample) and "live_workers" in repr(sample)
    result = CliRunner().invoke(cli.app, ["status", "-v", "--json", "--server-url", ac.client.base_url])
    assert result.exit_code == 0
    assert json.loads(result.stdout)["server"] == sample.server


def test_memory_scopes_stay_separate(monkeypatch):
    import psutil
    from acquirium.Server.app import _descendant_memory, _server_memory
    from acquirium.operations import _memory_lines

    server = _server_memory()
    assert server["rss_bytes"] > 0
    monkeypatch.setattr(psutil.Process, "children", lambda self, recursive: [self])
    memory = {"server": server, "descendants": _descendant_memory()}
    assert json.loads(json.dumps(memory))["descendants"][0]["rss_bytes"] > 0
    lines = list(_memory_lines(memory))
    assert "peak" in lines[0] and "current" in lines[0]
    assert "shared" in lines[1] and "peak" not in lines[2]

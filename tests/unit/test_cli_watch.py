"""`acquirium transform list --watch` and `inspect --watch`: successive
snapshots of a build, as the viewer shows them, until Ctrl+C."""

import time
from unittest.mock import Mock

import click
import pytest
from typer.testing import CliRunner

from acquirium import cli

HOUR = 3600 * 10**9
JAN_1 = 1_735_689_600 * 10**9  # 2025-01-01 UTC


def instance(scope, status, *, version="v1", failure=None, **extra):
    """An installed instance as ``Transforms.inspect`` reports it."""
    item = {"scope": scope, "status": status, "inputs": {}, "id": f"op:{scope}", "version": version,
            "outputs": {}, "parameters": {}, **extra}
    if failure is not None:
        item["failure"] = failure
    return item


def transform(name, *instances, error=None):
    return {"name": name, "status": "active", "error": error, "instances": list(instances)}


def snapshots():
    """Three inspections two seconds apart while Cleaning backfills."""
    held = {"frontier": JAN_1, "reflects": 4, "reason": "held", "by": [["cleaning", "hall"]]}
    failed = {"frontier": JAN_1 + 3 * HOUR, "reflects": 4, "reason": "failed", "kind": "function",
              "message": "ValueError: no readings", "windows": [[JAN_1 + 3 * HOUR, JAN_1 + 4 * HOUR]]}
    return [
        # The first snapshot is a baseline: nothing has been seen to move.
        [transform("cleaning",
                   instance("hall", "backfilling", failure={"frontier": JAN_1, "reflects": 4, "reason": "backfilling"}),
                   instance("library", "active")),
         transform("hourly", instance("hall", "stale", failure=held)),
         transform("alarm", instance("library", "failed", failure=failed)),
         transform("score", instance("hall", "active"))],
        # Cleaning's frontier advances, and Hourly follows it.
        [transform("cleaning",
                   instance("hall", "backfilling",
                            failure={"frontier": JAN_1 + 5 * HOUR, "reflects": 4, "reason": "backfilling"}),
                   instance("library", "active")),
         transform("hourly", instance("hall", "stale", failure={**held, "frontier": JAN_1 + 2 * HOUR})),
         transform("alarm", instance("library", "failed", failure=failed)),
         transform("score", instance("hall", "active"))],
        # Score is redeployed, and a correction sends Hourly's frontier back:
        # both start over. Cleaning finishes.
        [transform("cleaning", instance("hall", "active"), instance("library", "active")),
         transform("hourly", instance("hall", "stale", failure=held)),
         transform("alarm", instance("library", "failed", failure=failed)),
         transform("score", instance("hall", "activating", version="v2",
                                     failure={"frontier": None, "reflects": 5, "reason": "activating"}))],
    ]


def watch(monkeypatch, frames, args, interval=2):
    """Run the CLI with ``args`` against ``frames``, one interval apart, then
    press Ctrl+C; return the output and the requests made."""
    requests, clock = [], (n * interval for n in range(50))
    frames = iter(frames)

    class Client:
        _http = Mock()
        base_url = "http://test"

        def list_transforms(self):
            requests.append("list")
            return {"transforms": next(frames)}

        def inspect_transform(self, name, *, definition):
            assert not definition
            requests.append(("inspect", name))
            return {"transform": next(t for t in next(frames) if t["name"] == name)}

    shown = []

    def sleep(seconds):
        assert seconds == interval
        shown.append(None)
        if len(shown) == len(snapshots()):
            raise KeyboardInterrupt

    monkeypatch.setattr(cli, "_server_client", lambda *args: Client())
    monkeypatch.setattr(time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(time, "sleep", sleep)
    result = CliRunner().invoke(cli.app, args)
    assert result.exit_code == 0, result.output
    Client._http.close.assert_called_once()
    return result.output, requests


def table(output, frame):
    """The rows of one frame's table, as lists of cells."""
    frames = output.split("Acquirium — Transform status")[1:]
    lines = frames[frame].split("\n")[2:]
    rows = []
    for line in lines[1:]:
        if not line.strip():
            break
        rows.append(line.split())
    return rows, frames[frame]


def test_list_watch_shows_progress_holds_and_failures_until_interrupted(monkeypatch):
    output, requests = watch(monkeypatch, snapshots(), ["transform", "list", "--watch"])
    # Ctrl+C stops the viewer after three reads; it never asks the server
    # to do anything but report.
    assert requests == ["list", "list", "list"]
    assert output.count("Refreshing every 2s") == 3 and output.rstrip().endswith("Ctrl+C to exit")

    rows, first = table(output, 0)
    assert rows[0] == ["cleaning", "hall", "Backfilling", "2025-01-01", "—"]
    assert rows[2] == ["hourly", "hall", "Waiting", "2025-01-01", "—"]
    assert rows[3][:3] == ["alarm", "library", "Failed"]
    assert "2 current · 1 backfilling · 1 waiting · 1 failed" in first
    assert "hourly / hall waits on cleaning / hall" in first
    assert "alarm / library failed at 2025-01-01 03:00 – 2025-01-01 04:00: ValueError: no readings" in first

    # Two seconds later both frontiers have moved on.
    rows, _ = table(output, 1)
    assert rows[0] == ["cleaning", "hall", "Backfilling", "2025-01-01", "05:00", "0s", "ago"]
    assert rows[2] == ["hourly", "hall", "Waiting", "2025-01-01", "02:00", "0s", "ago"]

    # Cleaning became current, which is progress too. Hourly moved back and
    # Score was replaced, so neither has progress to show yet.
    rows, third = table(output, 2)
    assert rows[0] == ["cleaning", "hall", "Current", "—", "0s", "ago"]
    assert rows[2] == ["hourly", "hall", "Waiting", "2025-01-01", "—"]
    assert rows[4] == ["score", "hall", "Activating", "—", "—"]
    assert "2 current · 1 activating · 1 waiting · 1 failed" in third


def test_inspect_watch_follows_one_transform_with_its_bounds(monkeypatch):
    frames = [[transform("cleaning", instance("hall", "backfilling", active_from=JAN_1,
                                              failure={"frontier": JAN_1 + k * HOUR, "reflects": 4,
                                                       "reason": "backfilling"}))]
              for k in (1, 1, 3)]
    output, requests = watch(monkeypatch, frames, ["transform", "inspect", "cleaning", "--watch"])
    assert requests == [("inspect", "cleaning")] * 3
    rows, frame = table(output, 2)
    assert frame.split("\n")[2].split() == ["Transform", "Scope", "Status", "Active", "Next", "window", "Progress"]
    # The second snapshot saw no advance; the third did, at once.
    assert rows[0] == ["cleaning", "hall", "Backfilling", "2025-01-01", "–", "unbounded",
                       "2025-01-01", "03:00", "0s", "ago"]
    assert table(output, 1)[0][0][-1] == "—"


def test_summary_accounts_for_stale_scopes():
    from acquirium.views import summary_table

    header, row = summary_table([dict(name="score", instances=3, instance_statuses={"active": 2, "stale": 1})])
    counts = dict(zip(header.split()[2:], map(int, row.split()[2:]), strict=True))
    assert counts["Stale"] == 1 and sum(counts.values()) == 3


def test_one_shot_list_uses_server_counts(monkeypatch):
    class Client:
        base_url = "http://test"

        def list_transforms(self):
            return {"transforms": [{"name": "cleaning", "status": "active", "active_plan": "acquirium:x",
                                    "error": None, "warnings": [],
                                    "instances": 2, "instance_statuses": {"active": 2}}]}

    monkeypatch.setattr(cli, "_server_client", lambda *args: Client())
    result = CliRunner().invoke(cli.app, ["transform", "list"])
    assert result.output.splitlines()[1].split()[:3] == ["cleaning", "2", "2"]


@pytest.mark.parametrize("command,option,seconds", [
    (["list"], "-n", 0.5),
    (["inspect", "cleaning"], "--interval", 5),
])
def test_watch_interval_controls_sleep_and_heading(monkeypatch, command, option, seconds):
    output, requests = watch(monkeypatch, snapshots(),
                             ["transform", *command, "--watch", option, str(seconds)], seconds)
    assert len(requests) == 3
    assert output.count(f"Refreshing every {seconds:g}s") == 3


@pytest.mark.parametrize("args", [
    ["--watch", "-n", "0"], ["--watch", "--interval=-1"],
    ["--watch", "-n", "nan"], ["--watch", "-n", "inf"], ["-n", "5"],
])
def test_invalid_refresh_is_rejected_before_connecting(monkeypatch, args):
    monkeypatch.setattr(cli, "_server_client", lambda *a: pytest.fail("unexpected connection"))
    result = CliRunner().invoke(cli.app, ["transform", "list", *args])
    assert result.exit_code == 2
    assert "--interval" in click.unstyle(result.output)

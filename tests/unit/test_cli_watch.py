"""The list viewer polls summaries. Inspect follows one transform's instances."""
from unittest.mock import Mock, call

import click
import pytest
from typer.testing import CliRunner

from acquirium import cli

HOUR = 3600 * 10**9
JAN_1 = 1_735_689_600 * 10**9  # 2025-01-01 UTC


@pytest.fixture
def client(monkeypatch):
    client = Mock()
    monkeypatch.setattr(cli, "_server_client", lambda *args: client)
    return client


def watch(monkeypatch, client, args, frames, interval):
    """Interrupt after the last refresh. Verify the timer and connection cleanup."""
    sleep = Mock(side_effect=[None] * (frames - 1) + [KeyboardInterrupt])
    monkeypatch.setattr("time.sleep", sleep)
    result = CliRunner().invoke(cli.app, ["transform", *args, "--watch"])
    assert result.exit_code == 0, result.output
    assert sleep.call_args_list == [call(interval)] * frames
    client._http.close.assert_called_once()
    assert result.output.count(f"Refreshing every {interval:g}s") == frames
    assert result.output.rstrip().endswith("Ctrl+C to exit")
    return [" ".join(frame.split()) for frame in result.output.split("Acquirium — Transform status")[1:]]


def summary(**counts):
    return {"transforms": [dict(name="score", instances=sum(counts.values()), instance_statuses=counts)]}


def test_one_shot_list_accounts_for_stale_scopes(client):
    client.list_transforms.return_value = summary(active=2, stale=1)
    result = CliRunner().invoke(cli.app, ["transform", "list"])
    assert result.exit_code == 0, result.output
    header, row = result.output.splitlines()
    fields = dict(zip(header.split(), row.split(), strict=True))
    assert fields.pop("Transform") == "score" and fields.pop("Instances") == "3"
    assert fields["Current"] == "2" and fields["Stale"] == "1"
    assert sum(map(int, fields.values())) == 3


@pytest.mark.parametrize("options, interval", [([], 2), (["-n", ".5"], .5)])
def test_list_watch_reads_only_counts(client, monkeypatch, options, interval):
    frames = [summary(active=1, backfilling=1), summary(active=2)]
    client.list_transforms.side_effect = frames
    first, last = watch(monkeypatch, client, ["list", *options], len(frames), interval)
    assert "Instances Current Activating Building" in first
    assert "score 2 1 0 1" in first and "score 2 2 0 0" in last
    assert client.list_transforms.call_args_list == [call()] * len(frames)
    client.inspect_transform.assert_not_called()


def inspection(hour, held_hour, version="v1"):
    """A build advances, a correction reopens work and a scope gets replaced."""
    def scope(name, status, version="v1", **extra):
        return dict(scope=name, id=name, status=status, version=version, **extra)

    failed = dict(reason="failed", message="ValueError: no readings", windows=[[JAN_1 + 3 * HOUR, JAN_1 + 4 * HOUR]])
    held = dict(reason="held", by=[["cleaning", "hall"]], frontier=JAN_1 + held_hour * HOUR)
    building = dict(reason="backfilling", frontier=JAN_1 + hour * HOUR) if hour is not None else None
    return {"transform": dict(name="score", instances=[
        scope("hall", "backfilling" if building else "active", active_from=JAN_1, failure=building),
        scope("library", "active"),
        scope("gym", "held", failure=held, paused_upstream=["cleaning"]),
        scope("lab", "failed", failure=failed),
        scope("office", "active" if version == "v1" else "activating", version=version),
    ])}


@pytest.mark.parametrize("options, interval", [([], 2), (["--interval", "5"], 5)])
def test_inspect_watch_tracks_progress_and_resets(client, monkeypatch, options, interval):
    frames = [inspection(0, 0), inspection(0, 0), inspection(5, 2), inspection(None, 0, "v2")]
    client.inspect_transform.side_effect = frames
    first, same, moved, last = watch(monkeypatch, client, ["inspect", "score", *options], len(frames), interval)
    assert client.inspect_transform.call_args_list == [call("score", definition=False)] * len(frames)
    client.list_transforms.assert_not_called()
    assert "Transform Scope Status Active Next window Progress" in first
    assert "2 current · 1 backfilling · 1 held · 1 failed" in first
    assert "score / gym waits on cleaning / hall (paused)" in first
    assert "score / lab failed at 2025-01-01 03:00 – 2025-01-01 04:00: ValueError: no readings" in first
    assert "score hall Backfilling 2025-01-01 – unbounded 2025-01-01 —" in first
    assert same == first
    assert "score hall Backfilling 2025-01-01 – unbounded 2025-01-01 05:00 0s ago" in moved
    assert "score gym Held all 2025-01-01 02:00 0s ago" in moved
    assert "score hall Current 2025-01-01 – unbounded — 0s ago" in last
    assert "score gym Held all 2025-01-01 —" in last
    assert "score office Activating all — —" in last
    assert "2 current · 1 activating · 1 held · 1 failed" in last


@pytest.mark.parametrize("args", [
    ["--watch", "-n", "0"], ["--watch", "--interval=-1"],
    ["--watch", "-n", "nan"], ["--watch", "-n", "inf"], ["-n", "5"],
])
def test_invalid_refresh_is_rejected_before_connecting(monkeypatch, args):
    monkeypatch.setattr(cli, "_server_client", lambda *a: pytest.fail("unexpected connection"))
    result = CliRunner().invoke(cli.app, ["transform", "list", *args])
    assert result.exit_code == 2
    assert "--interval" in click.unstyle(result.output)

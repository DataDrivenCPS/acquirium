from itertools import count
from threading import Barrier, get_ident
from unittest.mock import Mock, create_autospec

import click
import polars as pl
import pytest
from requests import HTTPError, Response
from typer.testing import CliRunner

import acquirium.migration as migration
from acquirium.cli import app
from acquirium.Client.client import AcquiriumClient
from acquirium.internals.models import TimeseriesInfo, compute_stream_uri


@pytest.mark.parametrize("supports_deferral", [True, False], ids=["deferral", "older-destination"])
def test_migrate_prints_live_progress_to_stderr_and_summary_to_stdout(
    tmp_path, monkeypatch, supports_deferral,
):
    source_config, target_config = tmp_path / "source.toml", tmp_path / "target.toml"
    source_config.write_text('[server]\nport = 8001\n')
    target_config.write_text('[server]\nport = 8002\n')

    # The source has one reading and the destination starts empty.
    source = create_autospec(AcquiriumClient, instance=True)
    target = create_autospec(AcquiriumClient, instance=True)
    for client, port in ((source, 8001), (target, 8002)):
        client.address = f"http://127.0.0.1:{port}"
        client.engine_status.return_value = {"accepted": 0, "applied": 0, "fault": None}
    target.list_transforms.return_value = {"transforms": []}
    if not supports_deferral:
        missing = Response()
        missing.status_code = 404
        target.begin_migration_import.side_effect = HTTPError(response=missing)
    uri = str(compute_stream_uri("gateway", "flow"))
    columns = ["uri", "source_id", "stream_name", "value_kind"]
    source.sparql_query.return_value = {"columns": columns, "rows": [[uri, "gateway", "flow", "numeric"]]}
    target.sparql_query.return_value = {"columns": columns, "rows": []}
    source.timeseries_info_batch.return_value = {uri: TimeseriesInfo(row_count=1)}

    batch = pl.DataFrame({"ts": pl.Series([10], dtype=pl.Datetime("ns", "UTC")), "value": [1.0]})
    def source_batches(_uri, *, value_mode, **_bounds):
        if value_mode == "numeric":
            yield batch

    def target_batches(uri, **options):
        if target.insert_timeseries_arrow.called:
            yield from source_batches(uri, **options)

    def insert(_source_id, _table):
        target.begin_migration_import.assert_called_once_with()
        target.finish_migration_import.assert_not_called()
        return {"receipts": [{"published": True}]}

    source.timeseries_batches.side_effect = source_batches
    target.timeseries_batches.side_effect = target_batches
    target.insert_timeseries_arrow.side_effect = insert
    monkeypatch.setattr("acquirium.Client.client.AcquiriumClient", lambda host, port, ssl: {
        8001: source, 8002: target,
    }[port])
    # Advance the clock at each update so periodic progress is visible without a wait.
    monkeypatch.setattr(migration, "monotonic", count(0, 6).__next__)

    result = CliRunner().invoke(app, ["migrate", "--from", str(source_config), "--to", str(target_config)])

    assert result.exit_code == 0, result.output
    if supports_deferral:
        target.finish_migration_import.assert_called_once_with()
    else:
        target.finish_migration_import.assert_not_called()
    assert result.stdout.splitlines() == [
        "Found 1 raw streams and 1 legacy rows.",
        "Verified 1 readings in 1 destination streams.",
    ]
    messages = [
        "Checking source and destination servers...",
        "Reading stream registrations and row counts...",
        "Registering destination streams (1)...",
        "Copying (1/1) gateway/flow (empty destination)...",
        "  Copying (1/1) gateway/flow (empty destination) (1 processed, 6.0s elapsed)",
        "Copying (1/1) gateway/flow (empty destination) done (1 processed in 12.0s)",
        "Verifying (1/1) gateway/flow...",
        "  Verifying (1/1) gateway/flow (1 processed, 6.0s elapsed)",
        "Verifying (1/1) gateway/flow done (1 processed in 12.0s)",
        "Migration finished (42.0s).",
    ]
    if not supports_deferral:
        messages.insert(2, "Destination lacks import deferral. Upgrade the destination server to defer sealing.")
    assert result.stderr.splitlines() == messages


@pytest.mark.parametrize("conflict", [False, True], ids=["parallel-copy", "preflight-conflict"])
def test_parallel_migration_checks_all_streams_before_any_copy(tmp_path, monkeypatch, conflict):
    source_config, target_config = tmp_path / "source.toml", tmp_path / "target.toml"
    source_config.write_text('[server]\nport = 8001\n')
    target_config.write_text('[server]\nport = 8002\n')
    source = create_autospec(AcquiriumClient, instance=True)
    target = create_autospec(AcquiriumClient, instance=True)
    connections = []

    def open_connection():
        client = Mock(owner=get_ident())
        connections.append(client)
        return client

    for client, port in ((source, 8001), (target, 8002)):
        client.address = f"http://127.0.0.1:{port}"
        client.engine_status.return_value = {"accepted": 0, "applied": 0, "fault": None}
        client._new_connection.side_effect = open_connection
    target.list_transforms.return_value = {"transforms": []}
    rows = [[str(compute_stream_uri("gateway", name)), "gateway", name, "numeric"]
            for name in ("first", "second", "new")]
    columns = ["uri", "source_id", "stream_name", "value_kind"]
    source.sparql_query.return_value = {"columns": columns, "rows": rows}
    target.sparql_query.return_value = {"columns": columns, "rows": rows[:2]}
    source.timeseries_info_batch.return_value = {row[0]: TimeseriesInfo(row_count=2) for row in rows}
    populated = {row[0] for row in rows[:2]}
    target.timeseries_exists_batch.return_value = populated
    monkeypatch.setattr("acquirium.Client.client.AcquiriumClient", lambda _host, port, _ssl: {
        8001: source, 8002: target,
    }[port])

    # A barrier establishes that two preflight tasks ran at the same time.
    inspecting = Barrier(2)
    inspected = set()

    def inspect_stream(source_client, target_client, uri, _update, **_options):
        assert source_client.owner == target_client.owner == get_ident()
        inspecting.wait(timeout=5)
        if conflict and uri == rows[1][0]:
            raise ValueError("Destination readings differ")
        inspected.add(uri)
        return migration._Inspection(total=2, matched=1, windows=None)

    copying = Barrier(2)

    def copy_stream(source_client, target_client, uri, _registration, _checked, _count, _label, _progress,
                    **_options):
        assert source_client.owner == target_client.owner == get_ident()
        assert inspected == populated
        assert target.register_streams.called
        if uri in populated:
            copying.wait(timeout=5)
        return 2, 0

    copy = Mock(side_effect=copy_stream)
    monkeypatch.setattr(migration, "_inspect", inspect_stream)
    monkeypatch.setattr(migration, "_copy_stream", copy)

    result = CliRunner().invoke(app, [
        "migrate", "--from", str(source_config), "--to", str(target_config), "--workers", "2",
    ])

    if conflict:
        assert result.exit_code == 1
        assert "Destination readings differ" in result.stderr
        target.register_streams.assert_not_called()
        copy.assert_not_called()
    else:
        assert result.exit_code == 0, result.output
        assert "Verified 6 readings in 3 destination streams." in result.stdout
        assert copy.call_count == 3
    assert source._new_connection.call_count == target._new_connection.call_count == 2
    for connection in connections:
        connection._http.close.assert_called_once()


def test_transient_walks_chained_pyarrow_timeouts():
    from requests import HTTPError, Response
    from urllib3.exceptions import ReadTimeoutError

    raw_timeout = ReadTimeoutError(pool=None, url="/timeseries", message="Read timed out.")

    # Explicit __cause__ wrapping (e.g., `raise OSError(...) from raw_timeout`)
    try:
        try:
            raise raw_timeout
        except ReadTimeoutError as exc:
            raise OSError("Arrow stream read failed") from exc
    except OSError as wrapped_cause:
        assert migration._transient(wrapped_cause)

    # Implicit __context__ wrapping (e.g., exception raised inside an except handler)
    try:
        try:
            raise TimeoutError("timed out")
        except TimeoutError:
            raise RuntimeError("IPC reader failed")
    except RuntimeError as wrapped_context:
        assert migration._transient(wrapped_context)

    # Suppressed context (`from None`) must not treat unrelated errors as transient.
    try:
        try:
            raise TimeoutError("timed out")
        except TimeoutError:
            raise ValueError("Destination readings differ") from None
    except ValueError as suppressed:
        assert not migration._transient(suppressed)

    bad_request = Response()
    bad_request.status_code = 400
    assert not migration._transient(HTTPError(response=bad_request))


def test_batches_uses_migration_read_timeout():
    client = create_autospec(AcquiriumClient, instance=True)
    client.timeseries_batches.return_value = (_ for _ in ())
    assert list(migration._batches(client, "urn:stream:1", "numeric")) == []
    client.timeseries_batches.assert_called_once_with(
        "urn:stream:1",
        value_mode="numeric",
        view="stored",
        timeout=migration._READ_TIMEOUT_S,
    )


@pytest.mark.parametrize("policy", ["keep", "overwrite"])
def test_conflict_policy_inspects_each_stream_as_its_copy_starts(tmp_path, monkeypatch, policy):
    source_config, target_config = tmp_path / "source.toml", tmp_path / "target.toml"
    source_config.write_text('[server]\nport = 8001\n')
    target_config.write_text('[server]\nport = 8002\n')
    source = create_autospec(AcquiriumClient, instance=True)
    target = create_autospec(AcquiriumClient, instance=True)
    for client, port in ((source, 8001), (target, 8002)):
        client.address = f"http://127.0.0.1:{port}"
        client.engine_status.return_value = {"accepted": 0, "applied": 0, "fault": None}
    target.list_transforms.return_value = {"transforms": []}
    rows = [[str(compute_stream_uri("gateway", name)), "gateway", name, "numeric"] for name in ("first", "second")]
    columns = ["uri", "source_id", "stream_name", "value_kind"]
    source.sparql_query.return_value = {"columns": columns, "rows": rows}
    target.sparql_query.return_value = {"columns": columns, "rows": rows}
    source.timeseries_info_batch.return_value = {row[0]: TimeseriesInfo(row_count=2) for row in rows}
    target.timeseries_exists_batch.return_value = {row[0] for row in rows}
    monkeypatch.setattr("acquirium.Client.client.AcquiriumClient", lambda _host, port, _ssl: {
        8001: source, 8002: target,
    }[port])

    # Record whether each stream was inspected before or after the other copied.
    events = []

    def inspect_stream(_source, _target, uri, _update, *, on_conflict):
        assert on_conflict == policy
        events.append(("inspect", uri))
        return migration._Inspection(total=2, matched=1, windows=None, conflicts=1, pending=0)

    def copy_stream(_source, _target, uri, _registration, checked, _count, _label, _progress, *, on_conflict):
        assert on_conflict == policy and checked.conflicts == 1
        events.append(("copy", uri))
        return 1, 0

    monkeypatch.setattr(migration, "_inspect", inspect_stream)
    monkeypatch.setattr(migration, "_copy_stream", copy_stream)

    result = CliRunner().invoke(app, [
        "migrate", "--from", str(source_config), "--to", str(target_config), "--on-conflict", policy,
    ])

    assert result.exit_code == 0, result.output
    # No global preflight: the first stream copies before the second is compared.
    assert events == [("inspect", rows[0][0]), ("copy", rows[0][0]), ("inspect", rows[1][0]), ("copy", rows[1][0])]
    action = "Kept" if policy == "keep" else "Overwrote"
    assert result.stdout.splitlines() == [
        "Found 2 raw streams and 4 legacy rows.",
        f"{action} 1 conflicting destination readings for gateway/first.",
        f"{action} 1 conflicting destination readings for gateway/second.",
        "Verified 2 readings in 2 destination streams.",
        f"{action} 2 conflicting destination readings in total.",
    ]
    assert "Checking (1/2) gateway/first..." in result.stderr.splitlines()


def test_migrate_rejects_an_unknown_conflict_policy(tmp_path):
    config = tmp_path / "server.toml"
    config.write_text('[server]\nport = 8001\n')
    result = CliRunner().invoke(app, ["migrate", "--from", str(config), "--to", str(config), "--on-conflict", "newest"])
    assert result.exit_code == 2
    # Typer's Rich errors style each part of the option name when the
    # environment asks for colour, as CI does.
    assert "Invalid value for '--on-conflict'" in click.unstyle(result.output)

from itertools import count
from threading import Barrier, get_ident
from unittest.mock import Mock, create_autospec

import click
import polars as pl
import pytest
from typer.testing import CliRunner

import acquirium.migration as migration
from acquirium.cli import app
from acquirium.Client.client import AcquiriumClient
from acquirium.internals.models import TimeseriesInfo, compute_stream_uri


def test_migrate_prints_live_progress_to_stderr_and_summary_to_stdout(
    tmp_path, monkeypatch,
):
    source_config, target_config = tmp_path / "source.toml", tmp_path / "target.toml"
    source_config.write_text('[server]\nport = 8001\n')
    target_config.write_text('[server]\nport = 8002\n')

    # The source has one reading and the destination starts empty.
    source = create_autospec(AcquiriumClient, instance=True)
    target = create_autospec(AcquiriumClient, instance=True)
    for client, port in ((source, 8001), (target, 8002)):
        client.address = f"http://127.0.0.1:{port}"
        client.engine_status.return_value = {"layout": 11, "accepted": 0, "applied": 0, "fault": None}
    uri = str(compute_stream_uri("gateway", "flow"))
    columns = ["uri", "source_id", "stream_name", "value_kind"]
    source.sparql_query.return_value = {"columns": columns, "rows": [[uri, "gateway", "flow", "numeric"]]}
    target.sparql_query.return_value = {"columns": columns, "rows": []}
    source.timeseries_info_batch.return_value = {uri: TimeseriesInfo(row_count=1)}

    batch = pl.DataFrame({"ts": pl.Series([10], dtype=pl.Datetime("ns", "UTC")), "value": [1.0]})
    def source_batches(_uri, *, value_mode, **_bounds):
        assert value_mode == "typed"
        yield batch.select("ts", pl.col("value").alias("number"), pl.lit(None, pl.String).alias("text"))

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
    for client in (source, target):
        assert [c.kwargs["value_mode"] for c in client.timeseries_batches.call_args_list] == ["typed"]
    target.finish_migration_import.assert_called_once_with()
    assert result.stdout.splitlines() == [
        "Found 1 raw streams and 1 source rows.",
        "Verified 1 readings in 1 destination streams.",
    ]
    messages = [
        "Checking source and destination servers...",
        "Reading stream registrations and row counts...",
        "Registering destination streams (1)...",
        "Copying and verifying (1/1) gateway/flow (empty destination)...",
        "  Copying and verifying (1/1) gateway/flow (empty destination) (1 processed, 6.0s elapsed)",
        "Copying and verifying (1/1) gateway/flow (empty destination) done (1 processed in 12.0s)",
        "Migration finished (24.0s).",
    ]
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
        client.engine_status.return_value = {"layout": 11, "accepted": 0, "applied": 0, "fault": None}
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
        return 2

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
    assert list(migration._typed_batches(client, "urn:stream:1")) == []
    client.timeseries_batches.assert_called_once_with(
        "urn:stream:1",
        value_mode="typed",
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
        client.engine_status.return_value = {"layout": 11, "accepted": 0, "applied": 0, "fault": None}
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

    def copy_stream(_source, _target, uri, _registration, checked, _count, _label, _progress, *, on_conflict, expected):
        assert on_conflict == policy and checked.conflicts == 1
        events.append(("copy", uri))
        return 1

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
        "Found 2 raw streams and 4 source rows.",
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
    assert "Invalid value for '--on-conflict'" in click.unstyle(result.output)


@pytest.mark.parametrize("corrupt", [False, True])
def test_verification_chunks_bound_writes_and_check_new_keys_under_keep(monkeypatch, corrupt):
    """One typed pass, two ranges and no permission to keep a bad new value."""
    monkeypatch.setattr(migration, "TABLE_REQUEST_ROWS", 20)
    import pyarrow as pa

    monkeypatch.setattr("acquirium.Client.client.TABLE_REQUEST_ROWS", 2)
    source, target = Mock(), AcquiriumClient()
    times = pl.Series("ts", range(23), dtype=pl.Datetime("ns", "UTC"))
    rows = pl.DataFrame({"ts": times, "number": [float(i) for i in range(23)],
                         "text": pl.Series([None] * 23, dtype=pl.String)})
    source.timeseries_batches.side_effect = lambda *a, **kw: rows.iter_slices(13)
    sizes = []

    def write(path, **options):
        table = pa.ipc.open_stream(options["data"]).read_all()
        sizes.append(len(table))
        reply = Mock()
        reply.json.return_value = {"rows_inserted": len(table), "receipts": [{"published": True}]}
        return reply

    def verify(*a, **kw):
        assert kw["view"] == "stored" and kw["value_mode"] == "typed"
        frame = rows.with_columns((pl.col("number") + 1).alias("number")) if corrupt else rows
        yield from frame.iter_slices(3)

    monkeypatch.setattr(target, "_post_admitted", write)
    monkeypatch.setattr(target, "timeseries_batches", Mock(side_effect=verify))
    registration = migration._Registration("plant", "probe", "numeric")

    def copy():
        return migration._copy_range(source, target, "urn:probe", registration, None, lambda n: None,
                                     empty=True, on_conflict="keep", expected=[])

    if corrupt:
        with pytest.raises(RuntimeError, match="Verification failed"):
            copy()
        assert sizes == [2] * 10
    else:
        assert copy() == 23
        assert sizes == [2] * 10 + [3]
        assert target.timeseries_batches.call_count == 2
    source.timeseries_batches.assert_called_once()


def test_migration_waits_for_pending_publication_before_verification(monkeypatch):
    target = Mock()
    target.insert_timeseries_arrow.return_value = {"receipts": [{"sequence": 7, "published": False}]}
    target.engine_status.side_effect = [{"applied": 6, "fault": None}, {"applied": 7, "fault": None}]
    monkeypatch.setattr(migration, "sleep", lambda _: None)
    rows = pl.DataFrame({"ts": [1], "number": [1.0], "text": [None]})
    migration._write_batch(target, migration._Registration("plant", "probe", "numeric"), rows)
    assert target.engine_status.call_count == 2
    target.wait.assert_not_called()


def test_invalid_typed_export_rejected():
    source = Mock()
    source.timeseries_batches.return_value = (frame for frame in [pl.DataFrame({
        "ts": pl.Series([1], dtype=pl.Datetime("ns", "UTC")), "number": [1.0], "text": ["1"],
    })])
    with pytest.raises(ValueError, match="both number and text"):
        list(migration._typed_batches(source, "urn:probe"))
    source.timeseries_batches.assert_called_once()


@pytest.mark.parametrize("endpoint", ["source", "destination"])
def test_migration_requires_current_layout_before_registration(endpoint):
    """Refuse an incompatible server before starting an import or changing the catalog."""
    source, target = Mock(address="source"), Mock(address="destination")
    for client in (source, target):
        client.engine_status.return_value = {
            "layout": 10 if client.address == endpoint else 11, "accepted": 0, "applied": 0, "fault": None,
        }
    with pytest.raises(ValueError, match=f"The {endpoint} server uses an incompatible storage format") as error:
        migration.migrate_readings(source, target, dry_run=False, report=lambda _: None)
    assert "Both servers must use the Escapement 0.5 storage format." in str(error.value)
    target.begin_migration_import.assert_not_called()
    target.register_streams.assert_not_called()
    target.insert_timeseries_arrow.assert_not_called()


@pytest.mark.parametrize("corrupt", [False, True])
def test_keep_retries_verify_new_keys_against_the_original_chunk(monkeypatch, corrupt):
    """A disconnect cannot turn a wrong new reading into a kept conflict."""
    monkeypatch.setattr(migration, "_RETRY_DELAY_S", 0)
    source, target = Mock(), Mock()
    uri = str(compute_stream_uri("gateway", "flow"))
    for client in (source, target):
        client.engine_status.return_value = {"layout": 11, "accepted": 0, "applied": 0, "fault": None}
        client.sparql_query.return_value = {
            "columns": ["uri", "source_id", "stream_name", "value_kind"],
            "rows": [[uri, "gateway", "flow", "numeric"]],
        }
    source.timeseries_info_batch.return_value = {uri: TimeseriesInfo(row_count=3)}
    target.timeseries_exists_batch.return_value = {uri}
    rows = pl.DataFrame({
        "ts": pl.Series([1, 2, 3], dtype=pl.Datetime("ns", "UTC")),
        "number": [1., 2., 3.], "text": pl.Series([None] * 3, dtype=pl.String),
    })
    source.timeseries_batches.side_effect = lambda *args, **kwargs: rows.iter_slices()
    target.insert_timeseries_arrow.return_value = {"receipts": [{"published": True}]}
    # The first inspection drops. The successful inspection and copy both
    # see a pre-existing conflict between two gaps. Then readback drops.
    kept = rows.slice(1, 1).with_columns(number=pl.lit(20.))
    actual = rows.with_columns(number=pl.Series([10. if corrupt else 1., 20., 3.]))
    target.timeseries_batches.side_effect = [
        ConnectionError("inspection"), kept.iter_slices(), kept.iter_slices(),
        ConnectionError("readback"), actual.iter_slices(), actual.iter_slices(),
    ]
    report = []

    def copy():
        migration.migrate_readings(source, target, dry_run=False, report=report.append,
                                   on_conflict="keep", retries=2)

    if corrupt:
        with pytest.raises(ValueError, match="Destination readings differ.*at 1 UTC"):
            copy()
        target.finish_migration_import.assert_not_called()
    else:
        copy()
        assert "Verified 2 readings in 1 destination streams." in report
        assert "Kept 1 conflicting destination readings in total." in report
        target.finish_migration_import.assert_called_once()
    target.insert_timeseries_arrow.assert_called_once()

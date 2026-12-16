"""Exercise the external migration command with two disposable Acquirium stores.

Run explicitly with pytest from a checkout containing the pinned migration
commit. Both endpoints use the installed engine. This tests the HTTP copy
and fallback protocol without opening any historical database.
"""

from contextlib import ExitStack, closing
import runpy
from shutil import copytree
import subprocess

from escapement import EscapementError, Receipt, Timeout
from fastapi.testclient import TestClient
import polars as pl
import pytest

from acquirium.Client.client import AcquiriumClient
from acquirium.core import Core
from acquirium.Server.app import app
from acquirium.Server.manager import Manager
from acquirium.Storage import graph_store
from acquirium.internals.models import compute_stream_uri
from acquirium.transform_spec import FixedBucket
from acquirium.transforms import Output, output_reference
from tests import transform_calculations
from tests.epoch_helpers import _TestTransport, epoch_server, readings
from tests.transform_helpers import captured, declare, stream_input

MIGRATION_REVISION = "2fd4e65143742a3b15527e493b62411ebb911585"
FLOW = str(compute_stream_uri("pump", "flow"))
STATE = str(compute_stream_uri("pump", "state"))
TOTAL = output_reference("total", "total", "total")
REMOVED = output_reference("removed", "removed", "total")
FIRST, LAST = 1_000, 30_000_000_000
DELTA = {"flow": [(FIRST, 13.0)]}


@pytest.fixture
def migrate(tmp_path, monkeypatch):
    """Load only the unmodified external module against this checkout's client."""
    monkeypatch.setattr(graph_store, "BUNDLED_FILES", ())
    monkeypatch.setattr(Manager, "_build_embedding_indexes", lambda self: None)
    path = tmp_path / "migration.py"
    path.write_bytes(subprocess.check_output([
        "git", "show", f"{MIGRATION_REVISION}:src/acquirium/migration.py",
    ]))
    return runpy.run_path(str(path))["migrate_readings"]


def _declaration(name):
    """Reinstall a calculation from configuration after the raw copy finishes."""
    return declare(name, {"flow": stream_input(FLOW)}, {"total": Output()},
                   captured(transform_calculations.__file__, "Total"), window=FixedBucket("1h"))


def _built(manager):
    """Wait for all accepted receipts and their builds before comparing outputs."""
    engine = manager.core.engine
    snapshot = manager.core.wait(Receipt(engine.status()["accepted"]), built=True)
    failures = manager.core.failures(snapshot)
    assert not failures, str(failures)
    return snapshot.epoch


def _rows(client, uri, *, epoch=None):
    """Preserve integer nanoseconds in comparisons, including sub-microsecond offsets."""
    frame = client.timeseries_df(uri, epoch=epoch, view="stored")
    return frame.select(pl.col("ts").dt.epoch("ns"), "value").rows()


def _check(client, first, *, epoch=None):
    """Check the complete source and output trace, including gaps and typed text."""
    expected = [(FIRST, first), (LAST, 7.0)]
    assert _rows(client, FLOW, epoch=epoch) == expected
    assert _rows(client, STATE, epoch=epoch) == [(FIRST + 1, "007"), (LAST, "off")]
    assert _rows(client, TOTAL, epoch=epoch) == [(0, first + 7.0)]
    assert _rows(client, REMOVED, epoch=epoch) == []


def _seed(manager, client, *, wait_for_build=_built):
    """Produce duplicate keys, an obsolete version and a retired derived name."""
    client.register_streams([
        dict(source_id="pump", stream_name="flow", value_kind="numeric", property_uri="urn:pump:flow"),
        dict(source_id="pump", stream_name="state", value_kind="text"),
    ])
    client.insert_timeseries_batch("pump", {"flow": [(FIRST, 1.0)]}, request_id="old")
    client.insert_timeseries_batch("pump", {
        "flow": [(FIRST, 2.0), (FIRST, 5.0), (LAST, 7.0)],
        "state": [(FIRST + 1, "007"), (LAST, "off")],
    })
    manager.apply_transforms([_declaration("removed")])
    wait_for_build(manager)
    assert _rows(client, REMOVED) == [(0, 12.0)]
    manager.apply_transforms([_declaration("total")])
    wait_for_build(manager)
    _check(client, 5.0)


def _copy(migrate, fallback, destination, target):
    """Use the real serial client and FastAPI paths for both ends of the copy."""
    async def source_api(scope, receive, send):
        """Route the serial source request to its own manager for its entire response."""
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(app.state, "manager", fallback)
            await app(scope, receive, send)

    with closing(TestClient(source_api)) as http:
        source = AcquiriumClient("http://source.test")
        source._http.close()
        source._http = _TestTransport(http)
        _seed(fallback, source)
        before = source.engine_status()["accepted"]
        initial = target.engine_status()["accepted"]
        report = []
        migrate(source, target, dry_run=True, report=report.append)
        assert report == ["Found 2 raw streams and 4 legacy rows."]
        assert target.engine_status()["accepted"] == initial

        engine = destination.core.engine
        engine.begin_import("source", FIRST, LAST + 1)
        migrate(source, target, dry_run=False, report=report.append)
        assert report[-1] == "Verified 4 readings in 2 destination streams."
        copied = target.engine_status()["accepted"]
        migrate(source, target, dry_run=False, report=report.append)
        assert "Verified 4 already copied readings." in report
        assert target.engine_status()["accepted"] == copied
        assert source.engine_status()["accepted"] == before
        assert destination.resolve_storage_keys(["urn:pump:flow"]) == {"urn:pump:flow": FLOW}
        assert _rows(target, TOTAL) == []
        _built(destination)
        engine.advance_import("source", LAST + 1)
        engine.flush()
        assert engine.status()["sealed_files"] > 0
        destination.apply_transforms([_declaration("total")])
        _built(destination)
        engine.flush()
        assert engine.status()["change_log"] == 0
        _check(target, 5.0)
        _check(source, 5.0)


def _correct(manager, client):
    """Replay the only acknowledged delta, waiting for evaluation and sealing."""
    receipt, = client.insert_timeseries_batch("pump", DELTA, request_id="correction")["receipts"]
    _built(manager)
    manager.core.engine.flush()
    _check(client, 13.0)
    return receipt["sequence"]


def test_migrate_restart_correct_and_restore(tmp_path, migrate):
    """Keep old storage fenced, then reconcile a post-copy write before fallback."""
    old, new = tmp_path / "old", tmp_path / "new"
    store = new / "escapement"
    backup = tmp_path / "backup"
    with closing(Manager(data_dir=old, exact_only=True)) as fallback:
        fallback.recover_transforms()
        with epoch_server(new, read_batch_size=1) as (manager, _, acq):
            _copy(migrate, fallback, manager, acq.client)
            prior = _built(manager)

    # Both owners are closed. Verify an offline copy of the fallback,
    # including its graph and ledger, before accepting a new write.
    preserved = copytree(old, tmp_path / "preserved")
    with epoch_server(preserved) as (_, _, acq):
        _check(acq.client, 5.0)

    with epoch_server(new) as (manager, _, acq):
        _check(acq.client, 5.0)
        engine = manager.core.engine
        generation = engine.status()["generation"]
        sequence = _correct(manager, acq.client)
        assert engine.status()["generation"] > generation
        _check(acq.client, 5.0, epoch=prior)
        applied, = manager.core.epochs_of([sequence])
        epoch = engine.backup(backup)
        assert epoch == engine.status()["published"]

    # The backup covers the engine. Keep the matching graph and experiment
    # ledger in place, but make every original segment path inaccessible.
    store.rename(tmp_path / "offline")
    relocated = backup.rename(tmp_path / "restored")
    with epoch_server(new, engine_path=relocated) as (manager, _, acq):
        assert manager.core.epochs_of([sequence]) == [applied]
        _check(acq.client, 5.0, epoch=prior)
        _check(acq.client, 13.0, epoch=epoch)
        assert _correct(manager, acq.client) == sequence

    # A rollback after acknowledgement must replay the fenced delta first.
    with epoch_server(old) as (fallback, _, acq):
        _check(acq.client, 5.0)
        _correct(fallback, acq.client)


def test_pending_correction_recovers_after_segment_returns(tmp_path):
    """Force a publication fault after admission, then recover the original receipt."""
    store = tmp_path / "escapement"
    original = pl.DataFrame({
        "stream_uri": [FLOW], "ts": pl.Series([FIRST], dtype=pl.Datetime("ns", "UTC")), "value": [5.0],
    })
    correction = original.with_columns(pl.lit(13.0).alias("value"))
    with ExitStack() as cleanup:
        core = Core(store)
        try:
            prior = core.wait(core.ingest("pump", "initial", original).receipt).epoch
            core.engine.flush()
            assert core.engine.status()["sealed_files"] == 1

            # Hide only this fixture's sealed base. Publication must consult
            # it before comparing the old value to the correction.
            segment, = (store / "segments/sources").glob("*.parquet")
            hidden = segment.rename(tmp_path / "withheld.parquet")
            cleanup.callback(hidden.rename, segment)
            pending = core.ingest("pump", "correction", correction).receipt
            with pytest.raises(Timeout):
                core.wait(pending, timeout=0.5)
            status = core.engine.status()
            assert status["fault"]
            assert status["accepted"] == pending.sequence == status["applied"] + 1
            assert core.epochs_of([pending.sequence]) == [None]
        finally:
            # Keep the fault active through shutdown so a driver retry
            # cannot consume the queued request before the next open.
            core.close(drain=False)

        with pytest.raises(EscapementError, match=segment.stem):
            with closing(Core(store)):
                pytest.fail("opened a store with a missing segment")

    with closing(Core(store)) as core:
        assert readings(core.wait(pending), FLOW) == [13.0]
        assert readings(core.engine.snapshot(prior), FLOW) == [5.0]
        assert core.ingest("pump", "correction", correction).receipt == pending
        assert core.engine.status()["pending"] == 0
        core.engine.flush()

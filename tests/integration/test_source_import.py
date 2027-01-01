"""File drivers share Escapement's source import with the migration command."""

import time
from contextlib import closing
from types import SimpleNamespace

import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from acquirium.Server import app as server
from acquirium.Server import source_import
from acquirium.Server.source_import import DRIVER_RANGE, MIGRATION_RANGE, SourceImport
from acquirium.core import Core
from tests.epoch_helpers import readings


@pytest.fixture
def core(tmp_path):
    with closing(Core(tmp_path / "store", seal_after=0)) as core:
        yield core


@pytest.fixture
def imports(core):
    imports = SourceImport()
    yield imports
    imports.close()


def publish(core, time):
    """Publish one reading, and do the upkeep a pause before the next allows."""
    batch = pa.table({
        "stream": ["old"], "time": pa.array([time], type=pa.timestamp("ns", "UTC")),
        "number": [float(time)], "text": pa.nulls(1, pa.string()),
    })
    core.wait(core.engine.write("files", str(time), batch))
    core.engine.flush()


def parquet_rows(core):
    return core.engine.status()["upkeep"]["parquet_rows"]


def test_readings_are_sealed_once_after_every_driver_is_done(core, monkeypatch):
    with closing(TestClient(server.app)) as http:
        monkeypatch.setattr(server, "_source_import", SourceImport())
        monkeypatch.setattr(server.app.state, "manager", SimpleNamespace(core=core), raising=False)
        for holder in ("a", "b", "a"):  # Renewing is the same request.
            assert http.put(f"/engine/file-import/{holder}").status_code == 200
        for second in range(1, 5):
            publish(core, second)
        assert parquet_rows(core) == 0
        assert http.delete("/engine/file-import/a").status_code == 200
        publish(core, 5)
        assert parquet_rows(core) == 0
        for _ in range(2):  # The first reply may have been lost.
            assert http.delete("/engine/file-import/b").status_code == 200
        core.engine.flush()
        assert parquet_rows(core) == 5
        assert readings(core.engine.snapshot(), "old") == [1.0, 2.0, 3.0, 4.0, 5.0]


def test_a_stopped_driver_does_not_hold_forever(core, imports, monkeypatch):
    monkeypatch.setattr(source_import, "HOLD_SECONDS", 0.2)
    imports.hold(core.engine, "gone")
    assert core.engine.pending_import("source") == DRIVER_RANGE
    deadline = time.monotonic() + 10
    while core.engine.pending_import("source") is not None:
        assert time.monotonic() < deadline
        time.sleep(0.02)


def test_a_new_server_finishes_only_what_drivers_left(tmp_path):
    for begin, left in ((lambda i, e: i.hold(e, "a"), None),
                        (lambda i, e: i.begin_migration(e), MIGRATION_RANGE)):
        with closing(Core(tmp_path / "store", seal_after=0)) as core:
            before = SourceImport()
            begin(before, core.engine)
            before.close()
        with closing(Core(tmp_path / "store", seal_after=0)) as core:
            assert core.engine.pending_import("source") is not None
            SourceImport().recover(core.engine)
            assert core.engine.pending_import("source") == left


def test_a_migration_takes_over_from_drivers_and_gives_back(core, imports):
    engine = core.engine
    imports.hold(engine, "a")
    imports.begin_migration(engine)
    assert engine.pending_import("source") == MIGRATION_RANGE
    # A driver that finishes first must not end the migration's deferral.
    imports.hold(engine, "b")
    imports.release(engine, "b")
    assert engine.pending_import("source") == MIGRATION_RANGE
    imports.finish_migration(engine, lambda: None)
    assert engine.pending_import("source") == DRIVER_RANGE
    imports.finish_migration(engine, lambda: None)  # A resent request.
    assert engine.pending_import("source") == DRIVER_RANGE
    imports.release(engine, "a")
    assert engine.pending_import("source") is None


def test_an_import_registered_elsewhere_is_left_alone(core, imports):
    core.engine.begin_import("source", 0, 10)
    imports.hold(core.engine, "a")
    imports.release(core.engine, "a")
    assert core.engine.pending_import("source") == (0, 10)

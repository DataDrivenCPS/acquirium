"""Exercise the destination copier, restore and fenced rollback.

HTTP exchanges
travel over a pipe so the two FastAPI applications have separate managers.

Both run the installed release by default. Set LEGACY_PYTHON to an interpreter
with the previous Acquirium and Escapement to run the source on those instead.
Escapement's release check does this to test moving between releases.
"""

from base64 import b64decode, b64encode
from contextlib import contextmanager
import json
import os
from pathlib import Path
from select import select
from shutil import copytree
import subprocess
import sys

import httpx

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from acquirium.Client.client import AcquiriumClient
from tests.epoch_helpers import _TestTransport, epoch_server
from escapement import Receipt
import polars as pl
from acquirium.internals.models import compute_stream_uri
from acquirium.transform_spec import FixedBucket
from acquirium.transforms import Output, output_reference
from tests import transform_calculations
from tests.transform_helpers import captured, declare, stream_input

FLOW = str(compute_stream_uri("pump", "flow"))
STATE = str(compute_stream_uri("pump", "state"))
TOTAL = output_reference("total", "total", "total")
REMOVED = output_reference("removed", "removed", "total")
FIRST, LAST = 1_000, 30_000_000_000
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


def _seed(manager, client):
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
    _built(manager)
    assert _rows(client, REMOVED) == [(0, 12.0)]
    manager.apply_transforms([_declaration("total")])
    _built(manager)
    _check(client, 5.0)


def _source_endpoint(directory, seed):
    """Verify a closed source store before serving it through the pipe."""
    import duckdb
    from acquirium.Storage import graph_store
    from acquirium.Server.manager import Manager

    graph_store.BUNDLED_FILES = ()
    Manager._build_embedding_indexes = lambda self: None
    if seed:
        assert not directory.exists()
        with epoch_server(directory) as (manager, _, acq):
            _seed(manager, acq.client)
            acq.client.register_streams([dict(source_id="pump", stream_name="rpm", value_kind="numeric")])
            acq.client.insert_timeseries_batch("pump", {"rpm": _rpm()}, request_id="initial-rpm")
        # Take the whole closed directory, including the graph and ledger.
        copytree(directory, directory.parent / "backup")

    with duckdb.connect(str(directory / "escapement/catalog.duckdb"), read_only=True) as db:
        assert db.execute("SELECT layout FROM store_state").fetchone() == (11,)

    with epoch_server(directory, read_batch_size=8192) as (_, http, _):
        for line in sys.stdin:
            method, url, headers, body = json.loads(line)
            reply = http.request(method, url, headers=headers, content=b64decode(body))
            print(json.dumps([reply.status_code, b64encode(reply.content).decode()]), flush=True)


def _rpm():
    """Span multiple HTTP requests, including a partial final batch."""
    return [(i + 1, float(i % 701)) for i in range(20_031)]


if __name__ == "__main__":
    _source_endpoint(Path(sys.argv[1]), sys.argv[2] == "seed")
    sys.exit()


import pytest
from requests import HTTPError
from acquirium.migration import migrate_readings as migrate


@contextmanager
def source_server(directory, *, seed=False, replay=False):
    """Run the source application with its own interpreter and exclusive store.

    LEGACY_PYTHON selects that interpreter; the default is this one."""
    command = [
        os.environ.get("LEGACY_PYTHON") or sys.executable, "-BI", __file__, str(directory), "seed" if seed else "open",
    ]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as old:
        def forward(request):
            """Forward one buffered request to the old application's test transport."""
            # Only the recovery client can submit deltas. Exercise the
            # fence outside the application, just as at the ingress proxy.
            if not replay and request.url.path in {
                "/insert_timeseries", "/insert_timeseries_arrow", "/delete_timeseries",
            }:
                return httpx.Response(403, json={"detail": "writes fenced"})
            payload = [request.method, str(request.url), dict(request.headers), b64encode(request.content).decode()]
            print(json.dumps(payload), file=old.stdin, flush=True)
            assert select([old.stdout], [], [], 30)[0], "source endpoint timed out"
            line = old.stdout.readline()
            assert line, "source endpoint exited"
            status, body = json.loads(line)
            return httpx.Response(status, content=b64decode(body))

        source = AcquiriumClient("http://source.test")
        source._http.close()
        with httpx.Client(transport=httpx.MockTransport(forward)) as http:
            source._http = _TestTransport(http)
            yield source
    assert old.returncode == 0


def watermark(client):
    """A fence is usable only after all accepted requests have published."""
    state = client.engine_status()
    assert not state["fault"] and state["accepted"] == state["applied"], state
    return state["accepted"]


def submit(client, delta):
    """Replay one atomic operation under its original source and request ID."""
    key = delta["request_id"]
    if "delete" in delta:
        receipt = client.delete_timeseries("pump", "flow", delta["delete"], request_id=key)
    else:
        receipt, = client.insert_timeseries_batch(
            "pump", delta["rows"], replace=delta.get("replace", ()), request_id=key,
        )["receipts"]
    assert receipt["published"] and receipt["request_id"] == key, receipt
    client.wait(receipt)
    return receipt["sequence"]


def checked_deltas(journal, intents, start, end):
    """Reject a missing, repeated or reordered receipt before touching the fallback."""
    entries = json.loads(journal.read_text())
    if [entry["sequence"] for entry in entries] != list(range(start + 1, end + 1)):
        raise ValueError("incomplete receipt range")
    if [entry["delta"] for entry in entries] != json.loads(intents.read_text()):
        raise ValueError("request body differs from recorded intent")
    return [entry["delta"] for entry in entries]


def test_copy_restore_and_rollback(tmp_path, monkeypatch):
    """Resume a partial migration and reconcile acknowledged writes after restart."""
    monkeypatch.setattr("acquirium.Storage.graph_store.BUNDLED_FILES", ())
    monkeypatch.setattr("acquirium.Server.manager.Manager._build_embedding_indexes", lambda self: None)
    old, new = tmp_path / "old", tmp_path / "new"
    rpm = str(compute_stream_uri("pump", "rpm"))
    with source_server(old, seed=True) as source:
        _check(source, 5.0)
        assert _rows(source, rpm) == _rpm()
        before = watermark(source)
        with pytest.raises(HTTPError, match="writes fenced"):
            source.insert_timeseries_batch("pump", {"flow": [(FIRST, -1.0)]}, request_id="probe")
        assert watermark(source) == before
        with epoch_server(new, read_batch_size=8192) as (manager, _, acq):
            target = acq.client
            report = []
            initial = watermark(target)
            migrate(source, target, dry_run=True, report=report.append)
            assert watermark(target) == initial
            send = target._post_admitted

            def lose_reply(path, **kwargs):
                """Drop one HTTP reply inside a multi-request verification chunk."""
                reply = send(path, **kwargs)
                if path == "/insert_timeseries_arrow" and reply.json()["rows_inserted"] > 1_000:
                    # The first request can return immediately on admission.
                    # Wait for that publication before testing the partial image.
                    _built(manager)
                    raise ConnectionError("lost migration reply")
                return reply

            with monkeypatch.context() as patch:
                patch.setattr(target, "_post_admitted", lose_reply)
                with pytest.raises(ConnectionError, match="lost migration reply"):
                    migrate(source, target, dry_run=False, report=report.append)
            assert 0 < len(_rows(target, rpm)) < len(_rpm())
            assert manager.core.engine.pending_import("source") is not None

        with epoch_server(new, read_batch_size=8192) as (manager, _, acq):
            migrate(source, acq.client, dry_run=False, report=report.append)
            assert manager.core.engine.pending_import("source") is None
            # A lost reply just before release leaves no gap to trigger
            # another write. The next run must still finish the import.
            acq.client.begin_migration_import()
            applied = watermark(acq.client)
            migrate(source, acq.client, dry_run=False, report=report.append)
            assert watermark(acq.client) == applied
            assert manager.core.engine.pending_import("source") is None
            assert report[-1] == "Verified 20035 readings in 3 destination streams."
            assert watermark(source) == before
            manager.apply_transforms([_declaration("total")])
            _built(manager)
            manager.core.engine.flush()
            assert manager.core.engine.status()["sealed_files"] > 0
            _check(acq.client, 5.0)
            assert _rows(acq.client, rpm) == _rpm()

    # Before any new writes the preserved backup alone is a valid route.
    fallback = copytree(tmp_path / "backup", tmp_path / "fallback")
    with source_server(fallback) as restored:
        assert watermark(restored) == before
        _check(restored, 5.0)
        assert _rows(restored, rpm) == _rpm()

    # The fixture is the sole writer. Persist exact request bodies before
    # submission so an unknown outcome can be retried with the same ID.
    intents = tmp_path / "intents.json"
    intents.write_text(json.dumps([
        {"request_id": "correct", "rows": {"flow": [(FIRST, 13.0)], "state": [(FIRST + 1, "008")]}},
        {"request_id": "append", "rows": {"flow": [(LAST + 1, 4.0)]}},
        {"request_id": "remove", "delete": [LAST]},
        {"request_id": "replace", "rows": {"state": [(LAST + 2, "009")]}, "replace": ["state"]},
        {"request_id": "revise", "rows": {"flow": [(FIRST, 11.0)]}},
    ]))
    with epoch_server(new) as (manager, _, acq):
        _check(acq.client, 5.0)
        start = watermark(acq.client)
        for delta in json.loads(intents.read_text()):
            submit(acq.client, delta)
        _built(manager)
        manager.core.engine.flush()
        end = watermark(acq.client)
        assert end == start + 5
        manager.core.engine.backup(tmp_path / "saved")

    # Restore under a new path with the original segments inaccessible.
    (new / "escapement").rename(tmp_path / "offline")
    (tmp_path / "saved").rename(new / "escapement")

    def check_current(client):
        """Compare the complete logical image by name, preserving typed values."""
        assert _rows(client, FLOW) == [(FIRST, 11.0), (LAST + 1, 4.0)]
        assert _rows(client, STATE) == [(LAST + 2, "009")]
        assert _rows(client, TOTAL) == [(0, 15.0)]
        assert _rows(client, REMOVED) == []
        assert _rows(client, rpm) == _rpm()

    # Resolve the lost acknowledgement record with idempotent requests.
    # This also detects a changed request body before replay to the old store.
    journal = tmp_path / "receipts.json"
    with epoch_server(new) as (manager, _, acq):
        entries = [
            {"sequence": submit(acq.client, delta), "delta": delta}
            for delta in json.loads(intents.read_text())
        ]
        assert watermark(acq.client) == end
        check_current(acq.client)
        for broken in (entries[:2] + entries[3:], entries[::-1], entries + entries[-1:]):
            journal.write_text(json.dumps(broken))
            with pytest.raises(ValueError, match="incomplete receipt range"):
                checked_deltas(journal, intents, start, end)
        journal.write_text(json.dumps([dict(entries[0], delta=entries[1]["delta"]), *entries[1:]]))
        with pytest.raises(ValueError, match="request body"):
            checked_deltas(journal, intents, start, end)
        journal.write_text(json.dumps(entries))

    # A partial reconciliation cannot serve. Stop the old process after
    # two acknowledgements, then replay the entire range from the start.
    with source_server(fallback, replay=True) as restored:
        assert watermark(restored) == before
        for delta in checked_deltas(journal, intents, start, end)[:2]:
            submit(restored, delta)
        assert watermark(restored) == before + 2
        assert _rows(restored, TOTAL) == [(0, 24.0)]
    with source_server(fallback, replay=True) as restored:
        assert watermark(restored) == before + 2
        for index, delta in enumerate(checked_deltas(journal, intents, start, end), 1):
            assert submit(restored, delta) == before + index
        assert watermark(restored) == before + (end - start)
        check_current(restored)
    with source_server(fallback) as restored:
        assert watermark(restored) == before + 5
        check_current(restored)
        print(f"verified source {before}..{before + 5}, candidate {start}..{end}")

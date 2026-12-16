"""Copy a synthetic layout 8 store using a second interpreter and no network.

Run explicitly alongside rehearse_layout10.py. The old and new Acquirium
clients use their own native libraries. Relay HTTP requests and responses
over pipes so each FastAPI application sees only its own manager.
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

from acquirium.Client.client import AcquiriumClient
from tests.epoch_helpers import _TestTransport, epoch_server


def _legacy_endpoint(directory, seed):
    """Verify a closed layout 8 store before serving it through the pipe."""
    import duckdb
    from acquirium.Storage import graph_store
    from acquirium.Server.manager import Manager
    from rehearse_layout10 import _seed

    graph_store.BUNDLED_FILES = ()
    Manager._build_embedding_indexes = lambda self: None
    if seed:
        assert not directory.exists()
        with epoch_server(directory) as (manager, _, acq):
            # Layout 8 evaluates the small synchronous plan during publication.
            _seed(manager, acq.client, wait_for_build=lambda mgr: mgr.core.wait_for(mgr.core.engine.status()["accepted"]))
            acq.client.register_streams([dict(source_id="pump", stream_name="rpm", value_kind="numeric")])
            acq.client.insert_timeseries_batch("pump", {"rpm": _rpm()}, request_id="initial-rpm")
        # Take the whole closed directory, including the graph and ledger.
        copytree(directory, directory.parent / "backup")

    with duckdb.connect(str(directory / "escapement-epoch.duckdb"), read_only=True) as db:
        assert db.execute("SELECT layout FROM store_state").fetchone() == (8,)

    with epoch_server(directory, read_batch_size=8192) as (_, http, _):
        for line in sys.stdin:
            method, url, headers, body = json.loads(line)
            reply = http.request(method, url, headers=headers, content=b64decode(body))
            print(json.dumps([reply.status_code, b64encode(reply.content).decode()]), flush=True)


def _rpm():
    """Span multiple HTTP requests, including a partial final batch."""
    return [(i + 1, float(i % 701)) for i in range(20_031)]


if __name__ == "__main__":
    # The isolated interpreter loads archived Acquirium and test helpers.
    sys.path.append(str(Path(__file__).parent))
    _legacy_endpoint(Path(sys.argv[1]), sys.argv[2] == "seed")
else:
    import pytest
    from requests import HTTPError
    from acquirium.internals.models import compute_stream_uri
    from tests.rehearse_layout10 import (
        FIRST, LAST, FLOW, STATE, TOTAL, REMOVED, _built, _check, _declaration, _rows, migrate,
    )


@contextmanager
def legacy_server(directory, *, seed=False, replay=False):
    """Run the legacy application with its own interpreter and exclusive store."""
    command = [
        "uv", "run", "--offline", "--no-project", "--python", os.environ["LEGACY_PYTHON"],
        "python", "-BI", __file__, str(directory), "seed" if seed else "open",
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
            assert select([old.stdout], [], [], 30)[0], "legacy endpoint timed out"
            line = old.stdout.readline()
            assert line, "legacy endpoint exited"
            status, body = json.loads(line)
            return httpx.Response(status, content=b64decode(body))

        source = AcquiriumClient("http://legacy.test")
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
    return receipt["sequence"]


def checked_deltas(journal, intents, start, end):
    """Reject a missing, repeated or reordered receipt before touching the fallback."""
    entries = json.loads(journal.read_text())
    if [entry["sequence"] for entry in entries] != list(range(start + 1, end + 1)):
        raise ValueError("incomplete receipt range")
    if [entry["delta"] for entry in entries] != json.loads(intents.read_text()):
        raise ValueError("request body differs from recorded intent")
    return [entry["delta"] for entry in entries]


def test_copy_layout8(tmp_path, migrate, monkeypatch):
    """Resume a partial migration and reconcile acknowledged writes after restart."""
    old, new = tmp_path / "old", tmp_path / "new"
    rpm = str(compute_stream_uri("pump", "rpm"))
    with legacy_server(old, seed=True) as source:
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
            send = target.insert_timeseries_arrow

            def lose_reply(*args, **kwargs):
                """Lose a successful bulk write reply while the stream is incomplete."""
                reply = send(*args, **kwargs)
                if len(args[1]) > 1_000:
                    raise ConnectionError("lost migration reply")
                return reply

            with monkeypatch.context() as patch:
                patch.setattr(target, "insert_timeseries_arrow", lose_reply)
                with pytest.raises(ConnectionError, match="lost migration reply"):
                    migrate(source, target, dry_run=False, report=report.append)
            assert 0 < len(_rows(target, rpm)) < len(_rpm())

        with epoch_server(new, read_batch_size=8192) as (manager, _, acq):
            migrate(source, acq.client, dry_run=False, report=report.append)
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
    with legacy_server(fallback) as restored:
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
    with legacy_server(fallback, replay=True) as restored:
        assert watermark(restored) == before
        for delta in checked_deltas(journal, intents, start, end)[:2]:
            submit(restored, delta)
        assert watermark(restored) == before + 2
        assert _rows(restored, TOTAL) == [(0, 24.0)]
    with legacy_server(fallback, replay=True) as restored:
        assert watermark(restored) == before + 2
        for index, delta in enumerate(checked_deltas(journal, intents, start, end), 1):
            assert submit(restored, delta) == before + index
        assert watermark(restored) == before + (end - start)
        check_current(restored)
    with legacy_server(fallback) as restored:
        assert watermark(restored) == before + 5
        check_current(restored)
        print(f"verified legacy {before}..{before + 5}, candidate {start}..{end}")

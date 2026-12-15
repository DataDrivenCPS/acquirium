"""Copy a synthetic layout 8 store using a second interpreter and no network.

Run explicitly alongside rehearse_layout10.py. The old and new Acquirium
clients use their own native libraries. Relay HTTP requests and responses
over pipes so each FastAPI application sees only its own manager.
"""

from base64 import b64decode, b64encode
import json
import os
from pathlib import Path
from select import select
import subprocess
import sys
from tempfile import TemporaryDirectory

import httpx

from acquirium.Client.client import AcquiriumClient
from tests.epoch_helpers import _TestTransport, epoch_server


def _legacy_endpoint(directory):
    """Seed the old binary, verify its closed file, then serve read requests."""
    import duckdb
    from acquirium.Storage import graph_store
    from acquirium.Server.manager import Manager
    from rehearse_layout10 import _seed

    graph_store.BUNDLED_FILES = ()
    Manager._build_embedding_indexes = lambda self: None
    with epoch_server(directory) as (manager, _, acq):
        # Layout 8 evaluates the small synchronous plan during publication.
        _seed(manager, acq.client, wait_for_build=lambda mgr: mgr.core.wait_for(mgr.core.engine.status()["accepted"]))

    with duckdb.connect(str(directory / "escapement-epoch.duckdb"), read_only=True) as db:
        assert db.execute("SELECT layout FROM store_state").fetchone() == (8,)

    with epoch_server(directory, read_batch_size=1) as (_, http, _):
        for line in sys.stdin:
            method, url, headers, body = json.loads(line)
            reply = http.request(method, url, headers=headers, content=b64decode(body))
            print(json.dumps([reply.status_code, b64encode(reply.content).decode()]), flush=True)


if __name__ == "__main__":
    # The isolated interpreter loads archived Acquirium and test helpers.
    # Add just the directory containing the shared rehearsal assertions.
    sys.path.append(str(Path(__file__).parent))
    with TemporaryDirectory() as scratch:
        _legacy_endpoint(Path(scratch))
else:
    from tests.rehearse_layout10 import DELTA, _built, _check, _correct, _declaration, migrate


def test_copy_layout8(tmp_path, migrate):
    """Run the pinned migration against a real file-backed source and rebuild."""
    command = [
        "uv", "run", "--offline", "--no-project", "--python", os.environ["LEGACY_PYTHON"],
        "python", "-BI", __file__,
    ]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as old:
        def forward(request):
            """Forward one buffered request to the old application's test transport."""
            payload = [request.method, str(request.url), dict(request.headers), b64encode(request.content).decode()]
            print(json.dumps(payload), file=old.stdin, flush=True)
            assert select([old.stdout], [], [], 30)[0], "legacy endpoint timed out"
            line = old.stdout.readline()
            assert line, "legacy endpoint exited"
            status, body = json.loads(line)
            return httpx.Response(status, content=b64decode(body))

        source = AcquiriumClient("http://legacy.test")
        source._http.close()
        new = tmp_path / "new"
        with httpx.Client(transport=httpx.MockTransport(forward)) as http:
            source._http = _TestTransport(http)
            _check(source, 5.0)
            before = source.engine_status()["accepted"]
            with epoch_server(new) as (manager, _, acq):
                report = []
                migrate(source, acq.client, dry_run=False, report=report.append)
                assert report[-1] == "Verified 4 readings in 2 destination streams."
                assert source.engine_status()["accepted"] == before
                manager.apply_transforms([_declaration("total")])
                _built(manager)
                manager.core.engine.flush()
                assert manager.core.engine.status()["sealed_files"] > 0
                _check(acq.client, 5.0)

            with epoch_server(new) as (manager, _, acq):
                _check(acq.client, 5.0)
                _correct(manager, acq.client)

            # The destination is fenced. Bring the fallback up to the
            # single acknowledged correction before trusting it again.
            _check(source, 5.0)
            source.insert_timeseries_batch("pump", DELTA, request_id="correction")
            _check(source, 13.0)
    assert old.returncode == 0

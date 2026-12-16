"""HTTP admission pressure: refusals at capacity are retryable and leave no trace."""

from escapement import Capacity

from acquirium.internals.models import compute_stream_uri
from tests.epoch_helpers import epoch_server, pause_publication, readings


def test_http_capacity_is_retryable_and_unpublished_admission_is_not_visible(tmp_path):
    ref = str(compute_stream_uri("pressure", "probe"))
    with epoch_server(tmp_path, max_pending_requests=1) as (manager, http, client):
        client.register_streams([
            {"source_id": "pressure", "stream_name": "probe", "value_kind": "numeric"}
        ])
        with pause_publication(manager.core, tmp_path, ref):
            payload = {"source_id": "pressure", "stream_name": "probe", "values": [[1, 20]]}

            def write(request_id):
                """Submit the same payload without waiting for publication."""
                return http.post("/insert_timeseries", params={"wait": 0},
                                 json=[dict(payload, request_id=request_id)])

            # One request fills the queue while the calculation holds publication.
            response = write("first")
            assert response.status_code == 200, response.text
            receipt = response.json()["receipts"][0]
            assert receipt["accepted"] and not receipt["published"]
            # Accepted is not published: readers do not see the reading yet.
            assert readings(manager.core.engine.snapshot(), ref) == []
            refused = write("second")
            assert refused.status_code == 503 and refused.headers["Retry-After"] == "1"
            # Retrying the accepted ID is still safe with a full queue.
            retried = write("first")
            assert retried.status_code == 200
            assert retried.json()["receipts"][0]["sequence"] == receipt["sequence"]


def test_a_recording_refused_at_capacity_is_retryable_and_left_uncommitted(tmp_path, monkeypatch):
    with epoch_server(tmp_path, max_pending_requests=1) as (manager, http, _):
        # Declare a time-series output and store the first observation in a run.
        experiments = manager.experiments
        study = experiments.define("capacity")
        level = experiments.declare(study["template_id"], "level", "output", "timeseries", {})
        run = experiments.start(study["template_id"], {})["run_id"]
        entries = [{"form": "samples", "variable_id": level["variable_id"],
                    "samples": [["2026-01-01T00:00:00+00:00", 1.0]]}]
        endpoint = f"/experiments/runs/{run}/record"
        assert http.post(endpoint, json=entries).status_code == 200

        def over_capacity(*args, **kwargs):
            raise Capacity("request capacity reached")

        with monkeypatch.context() as patch:
            patch.setattr(manager.core.engine, "write_group", over_capacity)
            response = http.post(endpoint, json=entries)
        # The rejected request can be retried and creates no extra ledger observation.
        assert response.status_code == 503 and response.headers["Retry-After"] == "1"
        assert http.post("/experiments/runs/missing/record", json=entries).status_code == 404
        assert len(experiments.observations(study["template_id"])) == 1

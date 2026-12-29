"""Insert responses count normalized writes and metrics count submitted rows.
At DEBUG, the server also adds up the time of each step."""

import logging

import pyarrow as pa
import pyarrow.ipc as ipc

from acquirium.internals._log import insert_phases
from acquirium.Server.insert_stats import engine_progress, insert_stats
from tests.epoch_helpers import epoch_server


def test_json_and_arrow_count_normalized_writes_and_measure_submitted_rows(tmp_path):
    with epoch_server(tmp_path) as (_, http, client):
        client.register_streams([
            {"source_id": "metrics", "stream_name": name, "value_kind": "numeric"}
            for name in ("a", "b")
        ])
        insert_stats.snapshot_and_reset()
        try:
            # The second JSON request contains no reading and counts zero.
            for request_id, rows, expected in (
                ("json", [[1, 1.0], [1, 2.0], [2, None]], 1),
                ("null", [[3, None]], 0),
            ):
                response = http.post("/insert_timeseries", json=[{
                    "source_id": "metrics", "stream_name": "a",
                    "values": rows, "request_id": request_id,
                }])
                assert response.status_code == 200, response.text
                assert response.json()["rows_inserted"] == expected
            assert client.stream("metrics", "a").dataframe()["value"].to_list() == [2.0]

            table = pa.table({
                "source_id": ["metrics"] * 4,
                "stream_name": ["a", "a", "a", "b"],
                "ts": pa.array([1, 1, 3, 4], pa.timestamp("ns", tz="UTC")),
                "value": [3.0, 4.0, None, 5.0],
                # Extra columns are outside the Arrow insert contract.
                "operation": pa.nulls(4, pa.string()),
            })
            buffer = pa.BufferOutputStream()
            with ipc.new_stream(buffer, table.schema) as writer:
                writer.write_table(table)
            response = http.post(
                "/insert_timeseries_arrow", content=buffer.getvalue().to_pybytes(),
                headers={"X-Acquirium-Request-Id": "arrow"},
            )
            assert response.status_code == 200, response.text
            assert response.json()["rows_inserted"] == 2
            assert client.stream("metrics", "a").dataframe()["value"].to_list() == [4.0]
            assert client.stream("metrics", "b").dataframe()["value"].to_list() == [5.0]
        finally:
            summary = insert_stats.snapshot_and_reset()
        assert sorted(summary) == [("arrow", 4, 2), ("http", 4, 1)]


def test_debug_logging_times_each_step_of_an_arrow_insert(tmp_path, caplog):
    table = pa.table({
        "stream_name": ["a", "a"],
        "ts": pa.array([1, 2], pa.timestamp("ns", tz="UTC")),
        "value": [1.0, 2.0],
    })
    with epoch_server(tmp_path) as (_, _, client):
        client.register_streams([{"source_id": "timed", "stream_name": "a", "value_kind": "numeric"}])

        # At INFO nothing is recorded.
        caplog.set_level(logging.INFO, logger="acquirium.insert")
        insert_phases.drain()
        client.insert_timeseries_arrow("timed", table)
        assert insert_phases.drain() == {}

        # At DEBUG one request passes through each client and server step once.
        caplog.set_level(logging.DEBUG, logger="acquirium.insert")
        client.insert_timeseries_arrow("timed", table)
        steps = insert_phases.drain()
        assert {name: calls for name, (calls, _) in steps.items()} == dict.fromkeys(
            ["encode", "post", "receive", "decode", "name streams", "check streams",
             "split values", "sort", "engine write", "receipt"], 1)
        # The client's wait covers every step the server took.
        server = sum(seconds for name, (_, seconds) in steps.items() if name not in {"encode", "post"})
        assert server <= steps["post"][1]


def test_engine_progress_reports_only_what_changed():
    before = {"accepted": 5, "applied": 5, "pending": 0, "upkeep": {"settled_rows": 10, "settle_ns": 0}}
    after = {"accepted": 9, "applied": 7, "pending": 2, "sealed_files": 3,
             "upkeep": {"settled_rows": 30, "settle_ns": 4_000_000, "parquet_rows": 20, "parquet_bytes": 1_500_000}}

    text = engine_progress(before, after)
    assert "accepted 4 and published 2 requests, 2 pending" in text
    assert "settled 20 rows in 4.0 ms" in text
    assert "wrote 20 Parquet rows, 1.5 MB, 3 files" in text

    # An idle engine has nothing to report.
    assert engine_progress(before, before) is None

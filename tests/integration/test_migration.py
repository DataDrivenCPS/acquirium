"""Migrate and verify published readings through a real destination server."""

from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from math import inf, nextafter
from types import SimpleNamespace
from unittest.mock import create_autospec

import polars as pl
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient
from requests import HTTPError, Response

import acquirium as aq
import acquirium.migration as migration
from acquirium.Client.client import AcquiriumClient
from acquirium.Server.app import app
from acquirium.core import Core
from acquirium.internals.timestamps import time_ns
from acquirium.internals.models import TimeseriesInfo, compute_stream_uri
from acquirium.migration import migrate_readings
from tests.epoch_helpers import readings


def test_migration_import_keeps_partial_spans_native_across_restart(tmp_path, monkeypatch):
    @contextmanager
    def open_destination():
        """Serve just the migration routes against a real on-disk engine."""
        with closing(Core(tmp_path / "store", seal_after=0)) as core, closing(TestClient(app)) as http:
            monkeypatch.setattr(app.state, "manager", SimpleNamespace(core=core), raising=False)
            yield core, http

    def publish(core, key, time):
        """Publish one reading in the span this migration is loading."""
        batch = pa.table({
            "stream": ["old"], "time": pa.array([time], type=pa.timestamp("ns", "UTC")),
            "number": [float(time)], "text": pa.nulls(1, pa.string()),
        })
        core.wait(core.engine.write("archive", key, batch))

    route = "/engine/migration"
    with open_destination() as (core, http):
        engine = core.engine
        # Preserve a source import registered by another loader.
        engine.begin_import("source", 0, 10)
        assert http.put(route).status_code == 409
        assert http.delete(route).status_code == 409
        assert engine.pending_import("source") == (0, 10)
        engine.advance_import("source", 10)

        assert http.put(route).status_code == 200
        assert http.put(route).status_code == 200  # The first response may have been lost.
        publish(core, "first", 1)
        engine.flush()
        assert engine.status()["change_log"] == 0
        assert engine.status()["sealed_files"] == 0
        pending = engine.pending_import("source")
        assert pending is not None

    # Reopen as an interrupted loader would, with another reading in the same span.
    with open_destination() as (core, http):
        engine = core.engine
        assert engine.pending_import("source") == pending
        assert http.put(route).status_code == 200
        publish(core, "second", 2)
        engine.flush()
        assert engine.status()["upkeep"]["parquet_rows"] == 0
        # Failed evaluation must leave even a fully published import open.
        from escapement import Timeout
        with monkeypatch.context() as patch:
            def still_evaluating(sequence):
                assert sequence == engine.status()["applied"]
                raise Timeout("still evaluating")

            patch.setattr(core, "wait_for", still_evaluating)
            assert http.delete(route).status_code == 503
            assert engine.pending_import("source") == pending
        assert http.delete(route).status_code == 200
        assert http.delete(route).status_code == 200
        assert engine.pending_import("source") is None
        engine.flush()
        assert engine.status()["upkeep"]["parquet_rows"] == 2
        assert readings(engine.snapshot(), "old") == [1.0, 2.0]


def _typed_pages(rows, *, value_mode, view, start_ns=None, end_ns=None, timeout=None):
    """Serve one physical row per page with the same half-open bounds as the API."""
    assert value_mode == "typed" and view == "stored"
    frame = pl.DataFrame(
        [(ts, None, v) if isinstance(v, str) else (ts, v, None) for ts, v in sorted(rows)],
        schema={"ts": pl.Datetime("ns", "UTC"), "number": pl.Float64, "text": pl.String}, orient="row",
    )
    if start_ns is not None:
        frame = frame.filter(pl.col("ts").dt.epoch("ns") >= start_ns)
    if end_ns is not None:
        frame = frame.filter(pl.col("ts").dt.epoch("ns") < end_ns)
    yield from frame.iter_slices(1)


@pytest.mark.usefixtures("separate_server")
def test_migration_merges_with_live_readings_and_refuses_conflicts(tmp_path, monkeypatch):
    sender = create_autospec(AcquiriumClient, instance=True)
    sender.address = "http://sender:8000"
    sender.engine_status.return_value = {"layout": 11, "accepted": 1, "applied": 1, "fault": None}
    uri = str(compute_stream_uri("gateway", "temperature"))
    unused = str(compute_stream_uri("gateway", "unused"))
    later_uri = str(compute_stream_uri("gateway", "zz-later"))
    sender.sparql_query.return_value = {
        "columns": ["uri", "source_id", "stream_name", "property_uri", "value_kind", "unit", "quantity_kind"],
        "rows": [
            [uri, "gateway", "temperature", "urn:example:temperature", "numeric",
             "http://qudt.org/vocab/unit/DEG_C", "http://qudt.org/vocab/quantitykind/Temperature"],
            [uri, "gateway", "temperature", "urn:example:secondary-temperature", "numeric",
             "http://qudt.org/vocab/unit/DEG_F", "http://qudt.org/vocab/quantitykind/Temperature"],
            [unused, "gateway", "unused", None, "numeric", None, None],
            [later_uri, "gateway", "zz-later", None, None, None, None],
            [str(compute_stream_uri("derived:test", "mean")), "derived:test", "mean", None, "numeric", None, None],
            [str(compute_stream_uri("experiment/old", "samples")), "experiment/old", "samples",
             None, "numeric", None, None],
        ],
    }
    sender.timeseries_info_batch.return_value = {
        uri: TimeseriesInfo(row_count=4),
        unused: TimeseriesInfo(row_count=0),
        later_uri: TimeseriesInfo(row_count=1),
    }

    at = datetime(2026, 1, 1, microsecond=123456, tzinfo=timezone.utc)
    numeric = [(at, 21.5), (at + timedelta(microseconds=1), 22.0), (at + timedelta(microseconds=2), 23.0)]
    faults = [(at + timedelta(seconds=3), "Fault")]
    null_at = at + timedelta(seconds=4)
    live_numeric = [
        (at - timedelta(seconds=1), 20.0),
        (at + timedelta(milliseconds=1500), 44.0),
        (at + timedelta(seconds=5), 45.0),
    ]
    live_text = [(null_at, "Live status")]

    def source_batches(stream_uri, **options):
        assert stream_uri in {uri, unused, later_uri}
        rows = {uri: numeric + faults, unused: [], later_uri: [(at, 30.0)]}
        yield from _typed_pages(rows[stream_uri], **options)

    sender.timeseries_batches.side_effect = source_batches
    # Flush a missing batch while the merge still has destination rows to read.
    monkeypatch.setattr(migration, "TABLE_REQUEST_ROWS", 10)

    client = aq.init(data_dir=tmp_path, exact_only=True, timeout=60)
    try:
        def replay_later(value):
            """Seed a destination row with a number."""
            frame = pl.DataFrame({"stream_name": ["zz-later"], "ts": [at], "value": [value]})
            client.client.insert_timeseries_arrow("gateway", frame.to_arrow())

        report = []
        migrate_readings(sender, client.client, dry_run=True, report=report.append)
        assert report == ["Found 3 raw streams and 5 source rows."]
        sender.timeseries_info_batch.assert_called_once_with([uri, unused, later_uri], view="stored")
        sender.timeseries_df.assert_not_called()
        assert client.client.sparql_query(
            "SELECT ?stream WHERE { ?stream <urn:acquirium#sourceId> 'gateway' }",
            wait_for_fresh=True,
        )["rows"] == []

        # Leave a historical gap and add destination-only readings on both sides of it.
        client.register_streams([{
            "source_id": "gateway",
            "stream_name": "temperature",
            "property_uri": "urn:example:temperature",
            "value_kind": "numeric",
            "unit": "http://qudt.org/vocab/unit/DEG_C",
            "quantity_kind": "http://qudt.org/vocab/quantitykind/Temperature",
        }, {
            "source_id": "gateway",
            "stream_name": "zz-later",
        }, {
            "source_id": "live",
            "stream_name": "other",
            "value_kind": "numeric",
        }])
        client.insert_timeseries("gateway", "temperature", [numeric[0], numeric[2], *live_numeric, *live_text])
        replay_later(30.0)
        client.insert_timeseries("live", "other", [(at, 100.0)])
        wave = client.stream("gateway", "temperature")
        later = client.stream("gateway", "zz-later")
        # Registered without a kind, the destination stream is numeric.
        assert later.dataframe().rows() == [(at, 30.0)]

        # Detect a one-ULP conflict in the next source batch before filling the gap.
        conflict_at, exact = numeric[2]
        client.insert_timeseries("gateway", "temperature", [(conflict_at, nextafter(exact, inf))])
        applied = client.engine_status()["applied"]
        with pytest.raises(ValueError, match=f"Destination readings differ for {uri} at {time_ns(conflict_at)}"):
            migrate_readings(sender, client.client, dry_run=False, report=report.append)
        assert client.engine_status()["applied"] == applied
        assert numeric[1] not in wave.dataframe(value_mode="numeric").rows()
        client.insert_timeseries("gateway", "temperature", [numeric[2]])

        # The global preflight checks later streams before it writes any gaps.
        replay_later(31.0)
        applied = client.engine_status()["applied"]
        with pytest.raises(ValueError, match=f"Destination readings differ for {later_uri}"):
            migrate_readings(sender, client.client, dry_run=False, report=report.append)
        assert client.engine_status()["applied"] == applied
        assert numeric[1] not in wave.dataframe(value_mode="numeric").rows()
        replay_later(30.0)

        # Interrupt the run after its first missing batch has published.
        insert = client.client.insert_timeseries_arrow

        def interrupted(source_id, table):
            """Let the numeric gap publish and interrupt the text write."""
            if table["value"].to_pylist() == ["Fault"]:
                raise ConnectionError("interrupted copy")
            return insert(source_id, table)

        applied = client.engine_status()["applied"]
        sender.timeseries_batches.reset_mock()
        with monkeypatch.context() as patch:
            # Two sparse gaps exceed this budget and use a whole-stream pass.
            patch.setattr(migration, "_MAX_WINDOWS", 1)
            patch.setattr(client.client, "insert_timeseries_arrow", interrupted)
            with pytest.raises(ConnectionError, match="interrupted copy"):
                migrate_readings(sender, client.client, dry_run=False, report=report.append)
        assert not any("start_ns" in call.kwargs for call in sender.timeseries_batches.call_args_list)
        # Register the new catalog once and publish only the numeric gap.
        assert client.engine_status()["applied"] == applied + 2
        assert numeric[1] in wave.dataframe(value_mode="numeric").rows()
        assert wave.dataframe(value_mode="text").rows() == live_text

        # The retry reads the gap once. Verification uses retained rows.
        sender.timeseries_batches.reset_mock()
        applied = client.engine_status()["applied"]
        migrate_readings(sender, client.client, dry_run=False, report=report.append)
        assert client.engine_status()["applied"] == applied + 1
        bounded_reads = [call.kwargs for call in sender.timeseries_batches.call_args_list if "start_ns" in call.kwargs]
        fault_ns = pl.Series([faults[0][0]]).dt.epoch("ns")[0]
        assert [(read["start_ns"], read["end_ns"]) for read in bounded_reads] == [(fault_ns, fault_ns + 1)]
        assert "Verified 4 already copied readings." in report
        assert report[-1] == "Verified 5 readings in 3 destination streams."
        assert str(wave) == uri
        assert wave.dataframe().rows() == sorted(numeric + live_numeric)
        assert wave.dataframe(value_mode="text").rows() == faults + live_text
        assert later.dataframe().rows() == [(at, 30.0)]
        assert client.stream("live", "other").dataframe().rows() == [(at, 100.0)]
        # Add both property links while counting and copying one physical stream.
        points = client.client.sparql_query(f"""
            SELECT ?point ?unit WHERE {{
                ?point <https://brickschema.org/schema/Brick/ref#hasExternalReference> <{uri}> ;
                       <http://qudt.org/schema/qudt/hasUnit> ?unit .
            }}
            """, wait_for_fresh=True)
        assert sorted(map(tuple, points["rows"])) == [
            ("urn:example:secondary-temperature", "http://qudt.org/vocab/unit/DEG_F"),
            ("urn:example:temperature", "http://qudt.org/vocab/unit/DEG_C"),
        ]
        assert client.client.sparql_query(
            f"SELECT ?name WHERE {{ <{unused}> <urn:acquirium#refName> ?name }}",
            wait_for_fresh=True,
        )["rows"] == [["unused"]]

        # The source must finish publishing before it exports readings.
        applied = client.engine_status()["applied"]
        sender.engine_status.return_value = {"layout": 11, "accepted": 2, "applied": 1, "fault": None}
        with pytest.raises(ValueError, match="The source has pending or failed writes"):
            migrate_readings(sender, client.client, dry_run=False, report=report.append)
        assert client.engine_status()["applied"] == applied

        # A published Escapement source supports the same retry without rewriting readings.
        sender.engine_status.return_value["applied"] = 2
        migrate_readings(sender, client.client, dry_run=False, report=report.append)
        assert client.engine_status()["applied"] == applied
        assert client.engine_status()["accepted"] == applied

        # An unexplained count difference remains a failure.
        sender.timeseries_info_batch.return_value[uri] = TimeseriesInfo(row_count=5)
        with pytest.raises(RuntimeError, match="Source reading count changed"):
            migrate_readings(sender, client.client, dry_run=False, report=report.append)
        assert client.engine_status()["applied"] == applied
        sender.timeseries_info_batch.return_value[uri] = TimeseriesInfo(row_count=4)

        # A source text reading conflicts with a numeric reading of the same digits.
        first = numeric.pop(0)
        faults.insert(0, (at, str(first[1])))
        with pytest.raises(ValueError, match="Destination readings differ"):
            migrate_readings(sender, client.client, dry_run=False, report=report.append)
        assert client.engine_status()["accepted"] == applied
        assert wave.dataframe(value_mode="numeric").rows() == sorted([first, *numeric, *live_numeric])
        assert wave.dataframe(value_mode="text").rows() == faults[1:] + live_text
    finally:
        aq.shutdown()


@pytest.mark.usefixtures("separate_server")
def test_migration_retries_transient_failures_and_rechecks_partial_copies(tmp_path, monkeypatch):
    sender = create_autospec(AcquiriumClient, instance=True)
    sender.address = "http://sender:8000"
    unavailable = Response()
    unavailable.status_code = 503
    # The first health check finds the source server restarting.
    sender.health.side_effect = [HTTPError(response=unavailable), None]
    sender.engine_status.return_value = {"layout": 11, "accepted": 1, "applied": 1, "fault": None}
    uri = str(compute_stream_uri("gateway", "temperature"))
    sender.sparql_query.return_value = {
        "columns": ["uri", "source_id", "stream_name", "property_uri", "value_kind", "unit", "quantity_kind"],
        "rows": [[uri, "gateway", "temperature", None, "numeric", None, None]],
    }
    sender.timeseries_info_batch.return_value = {uri: TimeseriesInfo(row_count=3)}
    at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    # The last value is one pandas' default CSV parser reads 1 ULP low; the copy keeps its bits.
    rows = [(at + timedelta(seconds=index), value)
            for index, value in enumerate([0.0, 1.0, float.fromhex("0x1.2ced31fffffffp+127")])]

    def source_batches(stream_uri, **options):
        yield from _typed_pages(rows, **options)

    sender.timeseries_batches.side_effect = source_batches
    monkeypatch.setattr(migration, "TABLE_REQUEST_ROWS", 10)
    monkeypatch.setattr(migration, "_RETRY_DELAY_S", 0)

    client = aq.init(data_dir=tmp_path, exact_only=True, timeout=60)
    try:
        monkeypatch.setattr("acquirium.Client.client.TABLE_REQUEST_ROWS", 1)
        insert = client.client._post_admitted
        calls = []

        def dropped_once(path, **options):
            """Publish the first request before the connection drops on the second."""
            if path == "/insert_timeseries_arrow":
                table = pa.ipc.open_stream(options["data"]).read_all()
                calls.append(table["ts"].to_pylist())
                if len(calls) == 2:
                    raise ConnectionError("connection reset")
                if len(calls) == 1:
                    options["params"]["wait"] = 30
            return insert(path, **options)

        monkeypatch.setattr(client.client, "_post_admitted", dropped_once)
        report, progress = [], []
        migrate_readings(sender, client.client, dry_run=False, report=report.append,
                         progress=progress.append, retries=1)
        assert report[-1] == "Verified 3 readings in 1 destination streams."
        assert client.stream("gateway", "temperature").dataframe().rows() == rows
        # The repeated copy skips the reading the failed attempt published.
        assert [len(call) for call in calls] == [1, 1, 1, 1]
        assert calls[2] == calls[1]
        assert any(line.startswith("Checking servers failed") for line in progress)
        assert any(line.startswith("Copying (1/1) gateway/temperature failed: connection reset")
                   for line in progress)
        assert any(line.startswith("Rechecking (1/1) gateway/temperature") for line in progress)

        # A data error fails at once, and so does a transient error once retries run out.
        sender.health.side_effect = None
        monkeypatch.setattr(client.client, "_post_admitted", insert)
        rows[0] = (rows[0][0], 10.0)
        with pytest.raises(ValueError, match="Destination readings differ"):
            migrate_readings(sender, client.client, dry_run=False, report=report.append, retries=3)
        assert sender.timeseries_info_batch.call_count == 2
        sender.health.side_effect = HTTPError(response=unavailable)
        sender.health.reset_mock()
        with pytest.raises(HTTPError):
            migrate_readings(sender, client.client, dry_run=False, report=report.append, retries=2)
        assert sender.health.call_count == 3
    finally:
        aq.shutdown()


@pytest.mark.usefixtures("separate_server")
def test_migration_conflict_policies_keep_or_overwrite_destination_readings(tmp_path):
    sender = create_autospec(AcquiriumClient, instance=True)
    sender.address = "http://sender:8000"
    sender.engine_status.return_value = {"layout": 11, "accepted": 1, "applied": 1, "fault": None}
    uri = str(compute_stream_uri("gateway", "temperature"))
    sender.sparql_query.return_value = {
        "columns": ["uri", "source_id", "stream_name", "property_uri", "value_kind", "unit", "quantity_kind"],
        "rows": [[uri, "gateway", "temperature", None, "numeric", None, None]],
    }
    sender.timeseries_info_batch.return_value = {uri: TimeseriesInfo(row_count=4)}
    at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    stamps = [at + timedelta(seconds=index) for index in range(5)]
    source = list(zip(stamps, [1.0, 2.0, 3.0, 4.0]))

    def source_batches(stream_uri, **options):
        yield from _typed_pages(source, **options)

    sender.timeseries_batches.side_effect = source_batches

    # The installed canonical deliberately disagrees with every stored
    # number. Migration must compare physical readings even when resumed.
    (tmp_path / "offset.py").write_text("""import acquirium as aq
import polars as pl

class Offset(aq.CanonicalTransform):
    window = aq.Pointwise()

    def calculate(self, readings, context):
        return readings.select("time", pl.col("value") + 100).drop_nulls()

offset = Offset(name="offset", measurement=aq.Query().measurement(is_disconnected=True))
""")
    config = tmp_path / "acquirium.toml"
    config.write_text('[server]\ndata_dir="server"\nexact_only=true\n[[transforms]]\nspec="offset.py:offset"\n')
    client = aq.init(config, timeout=60)
    try:
        # One match, a text reading and a number that both conflict, one gap,
        # and one destination-only reading that every policy keeps.
        client.register_streams([{"source_id": "gateway", "stream_name": "temperature", "value_kind": "numeric"}])
        client.insert_timeseries("gateway", "temperature", [(stamps[0], 1.0), (stamps[2], 30.0), (stamps[4], 5.0)])
        result = client.insert_timeseries("gateway", "temperature", [(stamps[1], "Fault")])
        client.wait(result["receipts"][-1], built=True)
        wave = client.stream("gateway", "temperature")

        assert wave.dataframe()["value"].to_list() == [101., 130., 105.]
        report = []
        migrate_readings(sender, client.client, dry_run=True, report=report.append, on_conflict="keep")
        assert report == [
            "Found 1 raw streams and 4 source rows.",
            "Verified 1 already copied readings.",
            "Found 2 conflicting destination readings to keep.",
        ]

        # Keep fills the gap and leaves both conflicts.
        report, progress = [], []
        migrate_readings(sender, client.client, dry_run=False, report=report.append,
                         progress=progress.append, on_conflict="keep")
        assert not any(line.startswith("Preflight") for line in progress)
        assert "Checking (1/1) gateway/temperature..." in progress
        assert report == [
            "Found 1 raw streams and 4 source rows.",
            "Kept 2 conflicting destination readings for gateway/temperature.",
            "Verified 2 readings in 1 destination streams.",
            "Kept 2 conflicting destination readings in total.",
        ]
        assert wave.dataframe(view="raw", value_mode="numeric").rows() == [
            (stamps[0], 1.0), (stamps[2], 30.0), (stamps[3], 4.0), (stamps[4], 5.0),
        ]
        assert wave.dataframe(view="raw", value_mode="text").rows() == [(stamps[1], "Fault")]

        # Keeping again writes nothing.
        applied = client.engine_status()["applied"]
        migrate_readings(sender, client.client, dry_run=False, report=report.append, on_conflict="keep")
        assert client.engine_status()["applied"] == applied

        # The default still refuses before writing.
        with pytest.raises(ValueError, match="Destination readings differ"):
            migrate_readings(sender, client.client, dry_run=False, report=report.append)
        assert client.engine_status()["applied"] == applied

        # Overwrite replaces both, including the text reading, and verifies them.
        report = []
        migrate_readings(sender, client.client, dry_run=False, report=report.append, on_conflict="overwrite")
        assert report == [
            "Found 1 raw streams and 4 source rows.",
            "Overwrote 2 conflicting destination readings for gateway/temperature.",
            "Verified 4 readings in 1 destination streams.",
            "Overwrote 2 conflicting destination readings in total.",
        ]
        assert wave.dataframe(view="raw", value_mode="numeric").rows() == [*source, (stamps[4], 5.0)]
        assert wave.dataframe(view="raw", value_mode="text").rows() == []

        assert wave.dataframe()["value"].to_list() == [101., 102., 103., 104., 105.]
        # Interrupt after filling the gap, before releasing the import.
        # A restart must verify the physical values under the same canonical.
        client.delete_timeseries("gateway", "temperature", [stamps[2]])
        with pytest.MonkeyPatch.context() as patch:
            def interrupt():
                raise ConnectionError("before release")

            patch.setattr(client.client, "finish_migration_import", interrupt)
            with pytest.raises(ConnectionError, match="before release"):
                migrate_readings(sender, client.client, dry_run=False, report=report.append)
        aq.shutdown()
        client = aq.init(config, timeout=60)
        wave = client.stream("gateway", "temperature")
        assert wave.dataframe(view="raw").rows() == [*source, (stamps[4], 5.0)]
        # Nothing conflicts now, so the default policy passes without writing.
        applied = client.engine_status()["applied"]
        migrate_readings(sender, client.client, dry_run=False, report=report.append)
        assert client.engine_status()["applied"] == applied
        assert wave.dataframe()["value"].to_list() == [101., 102., 103., 104., 105.]
    finally:
        aq.shutdown()


def test_verified_copy_finishes_while_historical_build_is_blocked(tmp_path, monkeypatch):
    """A build already in progress must not gate physical copy or import release."""
    from time import monotonic, sleep
    from escapement import Timeout
    from tests.epoch_helpers import epoch_server
    from tests.transform_helpers import captured, declare, stream_input
    from acquirium.transforms import Output, output_reference

    monkeypatch.setattr("acquirium.Storage.graph_store.BUNDLED_FILES", ())
    monkeypatch.setattr("acquirium.Server.manager.Manager._build_embedding_indexes", lambda self: None)
    entered, release = tmp_path / "entered", tmp_path / "release"
    module = tmp_path / "historical.py"
    module.write_text(f'''import acquirium as aq
from pathlib import Path
import time

class Echo(aq.Transform):
    def calculate(self, inputs, context):
        Path({str(entered)!r}).touch()
        deadline = time.monotonic() + 30
        while not Path({str(release)!r}).exists():
            if time.monotonic() > deadline:
                raise RuntimeError("migration waited for a historical build")
            time.sleep(0.01)
        return {{"out": inputs["x"]["value"][0]}}
''')
    uri = str(compute_stream_uri("pump", "flow"))
    source = create_autospec(AcquiriumClient, instance=True)
    source.address = "http://source.test"
    source.engine_status.return_value = {"accepted": 1, "applied": 1, "fault": None, "layout": 11}
    source.sparql_query.return_value = {
        "columns": ["uri", "source_id", "stream_name", "value_kind"],
        "rows": [[uri, "pump", "flow", "numeric"]],
    }
    source.timeseries_info_batch.return_value = {uri: TimeseriesInfo(row_count=1)}
    row = pl.DataFrame({"ts": pl.Series([2000], dtype=pl.Datetime("ns", "UTC")),
                        "number": [3.0], "text": pl.Series([None], dtype=pl.String)})
    source.timeseries_batches.side_effect = lambda *args, **kwargs: row.iter_slices()

    with epoch_server(tmp_path / "server") as (manager, _, acq):
        acq.register_streams([dict(source_id="pump", stream_name="flow", value_kind="numeric")])
        acq.insert_timeseries("pump", "flow", [(1000, 2.0)])
        echo = declare("echo", {"x": stream_input(uri)}, {"out": Output()}, captured(module, "Echo"))
        try:
            # Return the real activation receipt early, then let inspection
            # adopt the published plan while its worker is still busy.
            with monkeypatch.context() as patch:
                def pending(*args, **kwargs):
                    raise Timeout("activation pending")

                patch.setattr(manager.core, "wait", pending)
                receipt = manager.apply_transforms([echo])["receipt"]
            deadline = monotonic() + 10
            while not entered.exists():
                assert monotonic() < deadline, manager.core.engine.snapshot().describe()
                sleep(0.01)
            assert manager.transforms.inspect("echo")["status"] != "active"
            migrate_readings(source, acq.client, dry_run=False, report=lambda line: None)
            assert manager.core.engine.pending_import("source") is None
            assert acq.client.timeseries_df(uri, view="stored")["value"].to_list() == [2.0, 3.0]
        finally:
            release.touch()
        snapshot = manager.core.wait_for(manager.core.engine.status()["accepted"], built=True)
        assert snapshot.applied >= receipt["sequence"]
        assert readings(snapshot, output_reference("echo", "echo", "out")) == [2.0, 3.0]

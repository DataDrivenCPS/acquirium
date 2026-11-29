"""The ledger's own transactions, on both backends.

Users reach the ledger only through a server started with aq.init(); the
tests that go through it live with the rest of the experiment tests. These
build the server's ledger in-process instead, because what they check, a
failure partway through a write or the order two writers commit in, cannot
be arranged from a client.
"""
import threading
from datetime import datetime, timedelta, timezone
from hashlib import sha256

import pytest

from acquirium.ExperimentSamples import sample_frame
from acquirium.Experiments import ExperimentStore
from acquirium.Storage.metadata_outbox import execute
from acquirium.internals.models import MAX_REQUEST_ROWS
from tests.epoch_helpers import all_readings

WHEN = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _count(store, table):
    with store._own_conn() as conn:
        return execute(conn, f"SELECT count(*) FROM {table}").fetchone()[0]


def _samples(store):
    return all_readings(store.samples.core)


def test_outbox_failure_rolls_back_lifecycle_write(ledger, monkeypatch):
    study = ledger.define("rollback")
    ledger.sync_metadata_graph()
    queue = ledger._queue_metadata

    def fail(conn, record):
        queue(conn, record)
        raise OSError("transaction failed")
    monkeypatch.setattr(ledger, "_queue_metadata", fail)
    with pytest.raises(OSError, match="transaction failed"):
        ledger.start(study["template_id"], {})
    assert ledger.runs(study["template_id"]) == []
    assert _count(ledger.store, "experiment_metadata_outbox") == 0


def _recorded_runs(ledger, count):
    study = ledger.define("batch reset")
    variable = ledger.declare(study["template_id"], "level", "output", "timeseries", {})
    runs = []
    for value in range(count):
        run = ledger.start(study["template_id"], {})
        ledger.record_batch(run["run_id"], [dict(form="samples", variable_id=variable["variable_id"],
                                                 samples=[[WHEN.isoformat(), float(value)]])])
        ledger.finish(run["run_id"], "succeeded")
        runs.append(run["run_id"])
    return study, runs


def test_an_interrupted_cleanup_is_finished_later(experiment_ledger, ledger, monkeypatch):
    store = ledger.store
    study, runs = _recorded_runs(ledger, 2)

    # The deletion commits first; a failure clearing the samples afterwards
    # leaves the runs deleted and their stream rows in place.
    def fail(refs):
        raise RuntimeError("clear failure")
    with monkeypatch.context() as patch:
        patch.setattr(store.samples, "clear", fail)
        with pytest.raises(RuntimeError, match="clear failure"):
            ledger.delete_runs(runs)
    assert ledger.runs(study["template_id"]) == []
    assert _count(store, "experiment_observations") == 0
    assert _count(store, "experiment_streams") == 2
    assert len(_samples(store)) == 2

    # A start that cannot clear them still starts, and keeps the rows.
    with monkeypatch.context() as patch:
        patch.setattr(store.samples, "clear", fail)
        ExperimentStore(experiment_ledger, graph_store=ledger.metadata_graph.graph_store)
    assert _count(store, "experiment_streams") == 2

    # A ledger without Escapement, which could not clear them, is refused
    # before it touches them.
    samples, store.samples = store.samples, None
    try:
        with pytest.raises(ValueError, match="sample store"):
            ExperimentStore(experiment_ledger, graph_store=ledger.metadata_graph.graph_store)
    finally:
        store.samples = samples
    assert _count(store, "experiment_streams") == 2

    # A later deletion finishes the earlier one but reports only its own.
    _, later = _recorded_runs(ledger, 1)
    assert ledger.delete_runs(later)["samples"] == 1
    assert _samples(store) == []
    assert _count(store, "experiment_streams") == 0


def test_a_start_finishes_an_interrupted_cleanup(experiment_ledger, ledger, monkeypatch):
    store = ledger.store
    _, runs = _recorded_runs(ledger, 1)
    with monkeypatch.context() as patch:
        patch.setattr(store.samples, "clear", lambda refs: (_ for _ in ()).throw(RuntimeError("clear failure")))
        with pytest.raises(RuntimeError):
            ledger.delete_runs(runs)
    ExperimentStore(experiment_ledger, graph_store=ledger.metadata_graph.graph_store)
    assert _samples(store) == []
    assert _count(store, "experiment_streams") == 0


def test_deleting_runs_clears_all_samples_in_one_request(ledger, monkeypatch):
    study = ledger.define("one request")["template_id"]
    level = ledger.declare(study, "level", "output", "timeseries", {})["variable_id"]
    runs = []
    for count in (50, 1):
        run = ledger.start(study, {})["run_id"]
        ledger.record_batch(run, [{
            "form": "samples", "variable_id": level,
            "samples": [(WHEN.replace(second=i), float(i)) for i in range(count)],
        }])
        ledger.finish(run, "succeeded")
        runs.append(run)

    # One clear request covers both streams regardless of the sample counts.
    assert len(_samples(ledger.store)) == 51
    clear, requests = ledger.store.samples.core.clear, []
    monkeypatch.setattr(ledger.store.samples.core, "clear", lambda *a: requests.append(a[2]) or clear(*a))
    assert ledger.delete_runs(runs) == {"runs": 2, "observations": 2, "annotations": 0, "samples": 51, "files": 0}
    assert len(requests) == 1 and _samples(ledger.store) == []
    assert ledger.runs(study) == []
    assert _count(ledger.store, "experiment_streams") == 0


def test_declaration_racing_the_same_label_is_idempotent(experiment_ledger, ledger, monkeypatch):
    other = ExperimentStore(experiment_ledger, graph_store=ledger.metadata_graph.graph_store)
    study = ledger.define("race")["template_id"]
    record_update = ledger.metadata_graph.record_update
    winning = []

    def interleave(*args, **kwargs):
        # Another caller commits the same declaration after this one has
        # read the existing variables but before it inserts.
        monkeypatch.setattr(ledger.metadata_graph, "record_update", record_update)
        winning.append(other.declare(study, "flow", "input", "scalar", {}))
        return record_update(*args, **kwargs)
    monkeypatch.setattr(ledger.metadata_graph, "record_update", interleave)
    retried = ledger.declare(study, "flow", "input", "scalar", {})
    [created] = winning
    assert created["created"] is True and retried["created"] is False
    assert created["variable_id"] == retried["variable_id"]
    assert [item["label"] for item in ledger.variables(study)] == ["flow"]
    with pytest.raises(ValueError, match="declared differently"):
        ledger.declare(study, "flow", "output", "scalar", {})


def test_declarations_load_only_the_labels_they_name(ledger, monkeypatch):
    study = ledger.define("scaling")["template_id"]
    ledger.declare_batch(study, [dict(label=f"x{i}", role="input", kind="scalar") for i in range(20)])
    hydrated, delivered = [], []
    read = ledger.metadata.read
    monkeypatch.setattr(ledger.metadata, "read", lambda kind, ids: hydrated.append(list(ids)) or read(kind, ids))
    update = ledger.metadata_graph.graph_store.metadata_update
    monkeypatch.setattr(ledger.metadata_graph.graph_store, "metadata_update",
                        lambda *args, **kwargs: delivered.append(args) or update(*args, **kwargs))
    # A new label compares against nothing, so it neither reads nor waits for
    # graph delivery of the Study's other declarations.
    ledger.declare(study, "new", "input", "scalar", {})
    assert hydrated == [] and delivered == []
    again = ledger.declare(study, "x3", "input", "scalar", {})
    assert again["created"] is False and len(hydrated) == 1 and len(hydrated[0]) == 1


def test_values_that_json_cannot_carry_are_rejected(ledger):
    # A client cannot send NaN or infinity, but the ledger must refuse them
    # from any caller.
    study = ledger.define("non-finite")
    scalar = ledger.declare(study["template_id"], "scalar", "output", "scalar", {})["variable_id"]
    data = ledger.declare(study["template_id"], "json", "output", "json", {})["variable_id"]
    run = ledger.start(study["template_id"], {})["run_id"]
    for variable, value in ((scalar, float("nan")), (scalar, float("inf")), (data, {"x": float("inf")})):
        with pytest.raises(ValueError):
            ledger.observe(run, variable, value=value)
    assert ledger.observations(study["template_id"]) == []


def test_recording_commits_before_publication_and_reads_at_the_recorded_epoch(ledger, tmp_path):
    from tests.epoch_helpers import pause_publication, readings

    study = ledger.define("recorded epochs")["template_id"]
    level = ledger.declare(study, "level", "output", "timeseries", {})["variable_id"]
    used = ledger.declare(study, "used", "input", "timeseries", {})["variable_id"]
    cost = ledger.declare(study, "cost", "output", "scalar", {})["variable_id"]
    run = ledger.start(study, {})["run_id"]
    core = ledger.store.samples.core
    # Hold publication while the sample and reference recordings commit.
    with pause_publication(core, tmp_path, "urn:plant:flow"):
        before = core.engine.status()["applied"]
        core.ingest("plant", "flow-1", sample_frame("urn:plant:flow", [(WHEN, 2.0)]))
        [sample] = ledger.record_batch(run, [
            {"form": "samples", "variable_id": level, "samples": [(WHEN, 1.0)]},
        ])
        ledger.record_batch(run, [
            {"form": "reference", "variable_id": used, "stream_uri": "urn:plant:flow", "interval": [WHEN, WHEN]},
            {"form": "value", "variable_id": cost, "value": 3},
        ])
        assert core.engine.status()["applied"] == before

    # Publication supplies the epoch for both stream recordings. A scalar
    # in the same batch does not depend on any engine epoch.
    epochs = {item["variable"]: item["epoch"] for item in ledger.observations(study)}
    [published] = core.epochs_of([sample["accepted"]])
    assert epochs == {"level": published, "used": published, "cost": None}
    snapshot = core.engine.snapshot(published)
    assert readings(snapshot, sample["stream_uri"]) == [1.0]
    assert readings(snapshot, "urn:plant:flow") == [2.0]


def test_runs_record_without_waiting_on_each_other(ledger, monkeypatch):
    study = ledger.define("concurrent")
    level = ledger.declare(study["template_id"], "level", "output", "timeseries", {})
    first, second = (ledger.start(study["template_id"], {})["run_id"] for _ in range(2))
    samples = ledger.store.samples
    method = "write_group" if samples.supports_groups else "write"
    write, other = getattr(samples, method), []

    def record_other_meanwhile(source, *args):
        # The first run is mid-recording; the second records and finishes.
        if source == f"experiment/{first}":
            other.append(threading.Thread(target=lambda: (
                ledger.record_batch(second, [dict(form="samples", variable_id=level["variable_id"],
                                                  samples=[[WHEN.isoformat(), 2.0]])]),
                ledger.finish(second, "succeeded"))))
            other[0].start()
            other[0].join(5)
            assert not other[0].is_alive()
        return write(source, *args)
    monkeypatch.setattr(samples, method, record_other_meanwhile)
    ledger.record_batch(first, [dict(form="samples", variable_id=level["variable_id"], samples=[[WHEN.isoformat(), 1.0]])])
    assert len(ledger.observations(study["template_id"])) == 2


def test_finishing_a_run_waits_for_a_recording_in_progress(ledger, monkeypatch):
    study = ledger.define("finish race")
    level = ledger.declare(study["template_id"], "level", "output", "timeseries", {})
    run = ledger.start(study["template_id"], {})["run_id"]
    samples = ledger.store.samples
    method = "write_group" if samples.supports_groups else "write"
    write, finishing = getattr(samples, method), []

    def finish_meanwhile(source, *args):
        # The streams are reserved; a finish now must wait for the commit.
        finishing.append(threading.Thread(target=ledger.finish, args=(run, "succeeded")))
        finishing[0].start()
        finishing[0].join(0.2)
        assert finishing[0].is_alive()
        return write(source, *args)
    monkeypatch.setattr(samples, method, finish_meanwhile)
    ledger.record_batch(run, [dict(form="samples", variable_id=level["variable_id"], samples=[[WHEN.isoformat(), 1.0]])])
    finishing[0].join()
    assert [item["variable"] for item in ledger.observations(study["template_id"])] == ["level"]
    assert ledger.runs(study["template_id"])[0]["status"] == "succeeded"


def test_recording_without_groups_rejects_oversized_batch_before_admission(ledger, monkeypatch):
    samples = ledger.store.samples
    monkeypatch.setattr(type(samples), "supports_groups", False)
    study = ledger.define("recording request limit")["template_id"]
    level = ledger.declare(study, "level", "output", "timeseries", {})["variable_id"]
    run = ledger.start(study, {})["run_id"]
    rows = [(WHEN + timedelta(microseconds=i), float(i)) for i in range(MAX_REQUEST_ROWS + 1)]
    accepted = samples.core.engine.status()["accepted"]

    with pytest.raises(ValueError, match=f"at most {MAX_REQUEST_ROWS:,} rows"):
        ledger.record_batch(run, [{"form": "samples", "variable_id": level, "samples": rows}])

    assert samples.core.engine.status()["accepted"] == accepted
    assert samples.settled().extent() == []
    assert ledger.observations(study) == []

    # Repeated keys count once, so this batch fits in one request.
    rows[-1] = rows[0][0], -1.0
    [receipt] = ledger.record_batch(run, [{"form": "samples", "variable_id": level, "samples": rows}])
    assert receipt["accepted"] == accepted + 1
    assert samples.settled().extent()[0]["count"] == MAX_REQUEST_ROWS


def test_missing_artifact_reference_does_not_leave_a_recording_intent(ledger, monkeypatch):
    # Artifact-only recordings can exercise the grouped ledger path without
    # calling the engine's optional grouped sample API.
    monkeypatch.setattr(type(ledger.store.samples), "supports_groups", True)
    study = ledger.define("referenced file")["template_id"]
    report = ledger.declare(study, "report", "output", "file", {})["variable_id"]
    run = ledger.start(study, {})["run_id"]
    data = b"experiment results"
    digest = sha256(data).hexdigest()
    entries = [{"form": "artifact_reference", "variable_id": report, "artifact_digest": digest}]

    with pytest.raises(ValueError, match="unknown artifact digest"):
        ledger.record_batch(run, entries, recording_id="report-reference")
    assert _count(ledger.store, "experiment_recordings") == 0
    assert ledger.observations(study) == []

    # An absent artifact can be attached and the original request retried.
    ledger.attach_file(run, report, "results.txt", "text/plain", data)
    [receipt] = ledger.record_batch(run, entries, recording_id="report-reference")
    assert receipt["sequence"] == 2
    ledger.finish(run, "succeeded")


def test_artifact_stays_available_until_a_pending_recording_finishes(ledger, monkeypatch):
    monkeypatch.setattr(type(ledger.store.samples), "supports_groups", True)
    study = ledger.define("shared file")["template_id"]
    report = ledger.declare(study, "report", "output", "file", {})["variable_id"]
    source, target = (ledger.start(study, {})["run_id"] for _ in range(2))
    data = b"experiment results"
    digest = ledger.attach_file(source, report, "results.txt", "text/plain", data)["digest"]
    ledger.finish(source, "succeeded")
    entries = [{"form": "artifact_reference", "variable_id": report, "artifact_digest": digest}]

    with monkeypatch.context() as patch:
        def interrupted(*args, **kwargs):
            raise OSError("interrupted before observing artifact")

        patch.setattr(ledger, "_write_recording", interrupted)
        with pytest.raises(OSError, match="interrupted before observing artifact"):
            ledger.record_batch(target, entries, recording_id="shared-report")

    # Deleting the only committed reference would leave recovery without the bytes.
    with pytest.raises(ValueError, match="pending experiment recording"):
        ledger.delete_runs([source])

    ledger.recover_recordings()
    ledger.delete_runs([source])
    [observation] = ledger.observations(study, run_id=target)
    assert observation["artifact_digest"] == digest
    assert ledger.artifact(digest)["data"] == data


def test_grouped_recording_recovers_after_its_samples_are_accepted(ledger, monkeypatch):
    from escapement import Capacity, Refused

    samples = ledger.store.samples
    if not samples.supports_groups:
        pytest.skip("needs native write groups")
    study = ledger.define("recoverable recording")["template_id"]
    level = ledger.declare(study, "level", "output", "timeseries", {})["variable_id"]
    cost = ledger.declare(study, "cost", "output", "scalar", {})["variable_id"]
    run = ledger.start(study, {})["run_id"]
    entries = [
        {"form": "samples", "variable_id": level, "samples": [
            (WHEN + timedelta(microseconds=i), float(i)) for i in range(10_001)
        ]},
        {"form": "value", "variable_id": cost, "value": 20},
    ]
    with monkeypatch.context() as patch:
        def capacity(*args):
            raise Capacity("inbox is full")

        patch.setattr(samples, "write_group", capacity)
        with pytest.raises(Capacity):
            ledger.record_batch(run, entries, recording_id="measured")
    assert ledger.observations(study) == []
    assert samples.settled().extent() == []

    with monkeypatch.context() as patch:
        def fail_outbox(*args):
            raise OSError("ledger commit interrupted")

        patch.setattr(ledger.metadata, "enqueue", fail_outbox)
        with pytest.raises(OSError, match="commit interrupted"):
            ledger.record_batch(run, entries, recording_id="measured")
    assert ledger.observations(study) == []
    assert samples.settled().extent()[0]["count"] == 10_001

    ledger.recover_recordings()
    receipts = ledger.record_batch(run, entries, recording_id="measured")
    assert len(ledger.observations(study)) == len(receipts) == 2
    assert samples.settled().extent()[0]["count"] == 10_001
    with pytest.raises(Refused, match="another payload"):
        ledger.record_batch(run, entries[:1], recording_id="measured")

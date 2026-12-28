"""Deleting source streams end to end: preview, graph cleanup, dependent
transforms, retirement, refusals, fresh registration and recovery.

Each test models its own tanks under its own source IDs on one shared
in-process server, so tests do not see each other's streams. Tests that
restart the server open their own.
"""
import importlib.util
import sys
import threading

import pytest
from escapement import NotFound

from acquirium.Client.acquirium import StreamDeletionFailed
from acquirium.Client.client import (
    DeletionPreviewStale, UnregisteredStreamError, StreamDeletingError,
    StreamIdentityChanged,
)
from acquirium.internals.internals_namespaces import (
    ACQUIRIUM_REF_NAME, ACQUIRIUM_SOURCE_ID, HAS_EXTERNAL_REFERENCE,
)
from rdflib import RDFS, Graph, Literal, URIRef
from acquirium.internals.models import compute_stream_uri
from acquirium.transforms import output_reference
from acquirium.Storage.stream_lifecycle import StreamDeleting
from requests import HTTPError
from tests.epoch_helpers import epoch_server, readings

S223 = "http://data.ashrae.org/standard223#"
TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"
NTU = "http://qudt.org/vocab/unit/NTU"
MINUTE = 60_000_000_000

CLASSES = '''import polars as pl

import acquirium as aq


class Mean(aq.Transform):
    inputs = ("turbidity",)
    outputs = {"mean": aq.Output()}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        return {"mean": inputs["turbidity"]["value"].mean()}


class Spread(aq.Transform):
    collection_inputs = ("turbidity",)
    outputs = {"low": aq.Output(), "high": aq.Output()}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        values = inputs["turbidity"]["value"]
        return {"low": values.min(), "high": values.max()}


class Double(aq.CanonicalTransform):
    window = aq.Pointwise()

    def calculate(self, readings, context):
        return readings.select("time", pl.col("value") * 2)
'''


@pytest.fixture(scope="module")
def classes(tmp_path_factory):
    root = tmp_path_factory.mktemp("deletion-classes")
    path = root / "deletion_classes.py"
    path.write_text(CLASSES)
    spec = importlib.util.spec_from_file_location("deletion_classes", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["deletion_classes"] = module
    spec.loader.exec_module(module)
    yield module
    sys.modules.pop("deletion_classes", None)


@pytest.fixture(scope="module")
def server(tmp_path_factory, classes):
    with epoch_server(tmp_path_factory.mktemp("deletion") / "data", read_batch_size=1) as opened:
        yield opened


@pytest.fixture
def system(server, classes):
    manager, http, client = server
    try:
        yield manager, client, classes
    finally:
        manager.apply_transforms([])


class Plant:
    """Two tanks under ``ns``, each with a turbidity property, and their
    streams ``t1`` and ``t2`` from source ``source``, written at 0 and 1 minute."""

    def __init__(self, manager, client, ns, *, write=True, second=True):
        self.manager, self.client = manager, client
        self.ns, self.source = f"urn:{ns}#", f"{ns}-source"
        T = self.ns
        client.insert_graph(f"""
            <{T}tank1> a <{T}Tank> ; <{S223}hasProperty> <{T}p1> .
            <{T}tank2> a <{T}Tank> ; <{S223}hasProperty> <{T}p2> .
        """, source_id=f"{ns}-model")
        names = ["t1", "t2"] if second else ["t1"]
        client.register_streams([
            dict(source_id=self.source, stream_name=name, property_uri=f"{T}p{name[1]}", unit=NTU,
                 quantity_kind=TURBIDITY) for name in names])
        if write:
            for name, rows in (("t1", [(0, 1.0), (MINUTE, 3.0)]), ("t2", [(0, 5.0), (MINUTE, 7.0)]))[:len(names)]:
                self.write(name, rows)

    def ref(self, name):
        return str(compute_stream_uri(self.source, name))

    def write(self, name, rows):
        result = self.manager.insert_timeseries_batch(self.source, {name: rows})
        self.manager.core.wait(result.receipt)
        return result

    def tanks(self):
        return self.client.query().entity(f"{self.ns}Tank", alias="tank")

    def turbidity(self):
        return self.tanks().measurement(alias="turbidity", quantity_kind=TURBIDITY)

    def values(self, ref, **options):
        return self.client.client.timeseries_df(ref, **options)["value"].to_list()

    def triples(self, subject):
        return triples(self.manager, subject)


def triples(manager, subject):
    """What the asserted data graphs say about ``subject``."""
    rows = manager.graph_store.sparql_query(
        f"SELECT ?p ?o WHERE {{ <{subject}> ?p ?o }}", include_dependencies=False, wait_for_fresh=True)
    return {(str(p), str(o)) for p, o in rows["rows"]}


def engine_id(manager, ref):
    return engine_id_at(manager, None, ref)


def engine_id_at(manager, epoch, ref):
    """The Escapement ID of ``ref`` at ``epoch`` (the latest by default)."""
    try:
        return manager.core.engine.snapshot(epoch).describe([ref])[0]["id"]
    except NotFound:
        return None


def install(manager, *transforms):
    return manager.apply_transforms(list(transforms))["transforms"]


def statuses(manager, name):
    return {item["scope"]: item["status"] for item in manager.transforms.inspect(name)["instances"]}


def test_preview_changes_nothing_and_shows_the_impact(system):
    manager, client, module = system
    plant = Plant(manager, client, "preview")
    mean = module.Mean(name="preview-mean", for_each=plant.tanks(), inputs={"turbidity": plant.turbidity()})
    install(manager, mean)
    before = (manager.graph_status()["source_version"], manager.transforms.state["digest"],
              manager.core.engine.status()["accepted"])

    preview = client.preview_stream_deletion(source_id=plant.source, stream_name="t1")

    assert (manager.graph_status()["source_version"], manager.transforms.state["digest"],
            manager.core.engine.status()["accepted"]) == before
    stream = preview["stream"]
    assert (stream["source_id"], stream["stream_name"], stream["stream_uri"]) == (plant.source, "t1", plant.ref("t1"))
    assert stream["engine_id"] == engine_id(manager, plant.ref("t1"))
    assert preview["readings"]["row_count"] == 2
    removed = {(row["subject"], row["predicate"]) for row in preview["graph"]["remove"]}
    assert (f"{plant.ns}p1", str(HAS_EXTERNAL_REFERENCE)) in removed
    assert all(row["subject"] in (plant.ref("t1"), f"{plant.ns}p1") for row in preview["graph"]["remove"])
    # The plant property stays; only its link goes.
    (point,) = preview["graph"]["points"]
    assert (point["uri"], point["generated"], point["removed"]) == (f"{plant.ns}p1", False, False)
    (transform,) = preview["transforms"]
    assert transform["name"] == "preview-mean"
    scopes = {item["scope"]: item for item in transform["instances"]}
    # tank1 loses its only input and waits; its output is retracted. tank2
    # keeps its binding and does no work.
    assert scopes[f"{plant.ns}tank1"]["status"] == "waiting"
    assert scopes[f"{plant.ns}tank1"]["work"]["change"] == "removed"
    assert scopes[f"{plant.ns}tank1"]["work"]["retract"]
    assert f"{plant.ns}tank2" not in scopes or scopes[f"{plant.ns}tank2"]["work"]["change"] == "unchanged"
    assert set(preview["expect"]) == {"stream_uri", "engine_id", "deletions", "graph_revision", "plan"}
    assert "recreate" in preview["notice"]
    # The stream is still there.
    assert plant.values(plant.ref("t1")) == [1.0, 3.0]


def test_preview_counts_what_readers_may_do(system):
    """A transform that keeps reading other streams is rebound, with
    direct work where the deleted one had readings. Its reader is exposed
    to that, and here rebound itself too, since its binding's context names
    the one tank left: its direct work covers what it could read, so
    nothing is counted again as potential work. The layout is the
    deployment preview's."""
    from acquirium.views import deletion_preview

    manager, client, module = system
    plant = Plant(manager, client, "preview-down")
    spread = module.Spread(name="preview-down-spread", inputs={"turbidity": plant.turbidity()})
    reader = module.Mean(name="preview-down-reader", inputs={"turbidity": spread.output("high")})
    install(manager, spread, reader)
    manager.core.wait_for(manager.core.engine.status()["accepted"], built=True)
    # The completed build can still have writes awaiting background
    # settlement. Drain them before comparing the full status, which
    # includes physical layout and maintenance counters.
    manager.core.engine.flush()
    status = manager.core.engine.status()

    preview = client.preview_stream_deletion(source_id=plant.source, stream_name="t1")

    assert manager.core.engine.status() == status
    (direct,) = found_work(preview, "preview-down-spread")
    (work,) = found_work(preview, "preview-down-reader")
    assert direct["change"] == "rebound" and direct["calculate"] == [[0, 60 * MINUTE]]
    assert work["change"] == "rebound" and work["affected_by"] == [
        {"transform": "preview-down-spread", "scope": "preview-down-spread"}]
    assert work["calculate"] == direct["calculate"]
    assert work["potential"] == {"anchors": [], "windows": 0, "input_rows": 0, "uncertain": False}
    assert (work["earliest"], direct["earliest"]) == (0, 0)
    lines = "\n".join(deletion_preview(preview))
    assert "preview-down-reader  rebound · ≤ 1 window" in lines
    assert "Potential downstream work" not in lines
    verbose = "\n".join(deletion_preview(preview, verbose=True))
    assert "preview-down-reader  (rebound)" in verbose and "Depends on" in verbose


def found_work(preview, name):
    """The preview work of each instance of transform ``name``."""
    return [item["work"] for t in preview["transforms"] if t["name"] == name for item in t["instances"]]


def test_delete_removes_the_stream_and_dependents_reconcile_then_rebind(system):
    manager, client, module = system
    plant = Plant(manager, client, "delete")
    mean = module.Mean(name="delete-mean", for_each=plant.tanks(), inputs={"turbidity": plant.turbidity()})
    install(manager, mean)
    out1 = output_reference("delete-mean", f"{plant.ns}tank1", "mean")
    out2 = output_reference("delete-mean", f"{plant.ns}tank2", "mean")
    assert plant.values(out1) == [2.0]
    held = manager.core.engine.snapshot()
    old = engine_id(manager, plant.ref("t1"))

    preview = client.preview_stream_deletion(source_id=plant.source, stream_name="t1")
    record = client.delete_stream(source_id=plant.source, stream_name="t1", expect=preview["expect"])

    assert (record["status"], record["step"], record["engine_id"]) == ("deleted", "retired", old)
    assert engine_id(manager, plant.ref("t1")) is None
    assert plant.values(plant.ref("t1")) == []
    # Registration and its link are gone; the plant property and t2 stay.
    assert plant.triples(plant.ref("t1")) == set()
    p1 = plant.triples(f"{plant.ns}p1")
    assert not any(p == str(HAS_EXTERNAL_REFERENCE) for p, _ in p1) and p1
    assert plant.values(plant.ref("t2")) == [5.0, 7.0]
    # The dependent instance waits and its output is retracted; tank2 is unaffected.
    manager.transforms.catch_up()
    assert statuses(manager, "delete-mean")[f"{plant.ns}tank1"] != "active"
    assert plant.values(out1) == []
    assert plant.values(out2) == [6.0]
    # A snapshot from before still reads the old readings.
    assert readings(held, plant.ref("t1")) == [1.0, 3.0]
    # The old registration is gone. A mixed batch must fail as a whole.
    (listed,) = client.deleted_streams(plant.source)
    assert (listed["stream_name"], listed["status"]) == ("t1", "deleted")
    with pytest.raises(UnregisteredStreamError):
        client.insert_timeseries_batch(plant.source, {"t1": [(2 * MINUTE, 1.0)], "t2": [(2 * MINUTE, 1.0)]})
    assert plant.values(plant.ref("t2")) == [5.0, 7.0]
    assert manager.lifecycle.active(plant.ref("t1")) is None
    client.register_streams([dict(source_id=plant.source, stream_name="t1", property_uri=f"{plant.ns}p1",
                                  unit=NTU, quantity_kind=TURBIDITY)])
    plant.write("t1", [(0, 11.0)])
    assert engine_id(manager, plant.ref("t1")) > old
    assert plant.values(plant.ref("t1")) == [11.0]
    manager.transforms.catch_up()
    manager.core.wait_for(manager.core.engine.status()["accepted"], built=True)
    assert statuses(manager, "delete-mean")[f"{plant.ns}tank1"] == "active"
    assert plant.values(out1) == [11.0]
    # A retry returns the original record without touching the new registration.
    again = client.delete_stream(source_id=plant.source, stream_name="t1", request_id=record["request_id"])
    assert again == record
    assert plant.values(plant.ref("t1")) == [11.0]


def test_outputs_and_replacements_are_refused_and_raw_sources_are_deleted(system):
    manager, client, module = system
    plant = Plant(manager, client, "owned")
    spread = module.Spread(name="owned-spread", inputs={"turbidity": plant.turbidity()})
    doubled = module.Double(name="owned-double", measurement=plant.turbidity())
    install(manager, spread, doubled)
    outputs = [stream for item in manager.transforms.inspect("owned-spread")["instances"]
               for stream in item.get("outputs", {}).values()]
    assert len(outputs) == 2
    before = manager.graph_status()["source_version"], manager.transforms.state["digest"]
    computed = sorted(plant.values(ref) for ref in outputs)
    assert computed == [[2.0], [14.0]]
    for ref in outputs:
        with pytest.raises(Exception, match="output of transform 'owned-spread'"):
            client.delete_stream(stream=ref)
    replacement = [s for item in manager.transforms.inspect("owned-double")["instances"]
                   for s in item.get("outputs", {}).values()][0]
    with pytest.raises(Exception, match="owned-double"):
        client.preview_stream_deletion(stream=replacement)
    assert (manager.graph_status()["source_version"], manager.transforms.state["digest"]) == before
    assert sorted(plant.values(ref) for ref in outputs) == computed
    assert plant.values(plant.ref("t1")) == [2.0, 6.0]  # canonical reads the replacement

    # The preview targets the raw stream and shows the chain over it.
    preview = client.preview_stream_deletion(source_id=plant.source, stream_name="t1")
    assert preview["stream"]["stream_uri"] == plant.ref("t1")
    assert [stage["transform"] for stage in preview["canonical"]] == ["owned-double"]
    record = client.delete_stream(source_id=plant.source, stream_name="t1")
    assert record["status"] == "deleted"
    assert plant.values(plant.ref("t1"), view="raw") == []
    assert plant.values(plant.ref("t2")) == [10.0, 14.0]


def test_a_registration_never_written_is_deleted_with_its_generated_point(system):
    manager, client, module = system
    source = "unwritten-source"
    client.register_streams([dict(source_id=source, stream_name="idle", label="Idle sensor")])
    ref = str(compute_stream_uri(source, "idle"))
    point = f"{ref}__point"
    assert triples(manager, point)
    preview = client.preview_stream_deletion(stream="idle")
    assert preview["stream"]["engine_id"] is None and preview["readings"]["row_count"] == 0
    assert [(p["generated"], p["removed"]) for p in preview["graph"]["points"]] == [(True, True)]
    record = client.delete_stream(source_id=source, stream_name="idle")
    assert (record["status"], record["engine_id"]) == ("deleted", None)
    assert triples(manager, ref) == set() and triples(manager, point) == set()
    # A bare name two sources share is refused with both, never guessed.
    client.register_streams([dict(source_id=s, stream_name="twin") for s in ("twin-a", "twin-b")])
    with pytest.raises(HTTPError, match="ambiguous.*twin-a.*twin-b"):
        client.preview_stream_deletion(stream="twin")


def test_retry_by_name_after_registration_is_gone(system):
    _, client, _ = system
    client.register_streams([dict(source_id="roof", stream_name="rainfall")])
    request = dict(stream="rainfall", request_id="lost-reply")
    deleted = client.delete_stream(**request)
    assert client.delete_stream(**request) == deleted
    assert client.delete_stream(stream=deleted["stream_uri"], request_id="lost-reply") == deleted

    # A different source has since claimed the same bare name.
    other = dict(source_id="garden", stream_name="rainfall")
    client.register_streams([other])
    assert client.delete_stream(**request) == deleted
    with pytest.raises(HTTPError, match="another stream"):
        client.delete_stream(**other, request_id="lost-reply")
    assert client.preview_stream_deletion(stream="rainfall")["stream"]["source_id"] == "garden"


def test_stale_confirmations_refresh_or_refuse(system):
    manager, client, module = system
    plant = Plant(manager, client, "stale")
    preview = client.preview_stream_deletion(source_id=plant.source, stream_name="t1")
    # Ordinary readings do not invalidate a confirmation.
    plant.write("t1", [(2 * MINUTE, 4.0)])
    # An unrelated graph edit does: the server refreshes the preview.
    client.insert_graph(f"<{plant.ns}tank3> a <{plant.ns}Tank> .", source_id="stale-other")
    with pytest.raises(DeletionPreviewStale) as stale:
        client.delete_stream(source_id=plant.source, stream_name="t1", expect=preview["expect"])
    fresh = stale.value.preview
    assert fresh["expect"]["graph_revision"] > preview["expect"]["graph_revision"]
    assert fresh["readings"]["row_count"] == 3
    assert plant.values(plant.ref("t1")) == [1.0, 3.0, 4.0]
    # A later stream under the same name is never deleted by the old preview.
    first = client.delete_stream(source_id=plant.source, stream_name="t1", expect=fresh["expect"])
    client.register_streams([dict(source_id=plant.source, stream_name="t1", property_uri=f"{plant.ns}p1")])
    plant.write("t1", [(0, 9.0)])
    with pytest.raises(StreamIdentityChanged):
        client.delete_stream(source_id=plant.source, stream_name="t1", expect=fresh["expect"])
    assert plant.values(plant.ref("t1")) == [9.0]
    second = client.delete_stream(source_id=plant.source, stream_name="t1")
    assert second["request_id"] != first["request_id"]
    assert len(client.deleted_streams(plant.source)) == 2


def test_a_write_validated_before_the_block_lands_before_the_retirement(system):
    manager, client, module = system
    plant = Plant(manager, client, "race")
    old = engine_id(manager, plant.ref("t1"))
    validated, release = threading.Event(), threading.Event()
    ingest = manager.core.ingest

    def slow_ingest(*args, **kwargs):
        validated.set()
        release.wait(10)
        return ingest(*args, **kwargs)

    manager.core.ingest = slow_ingest
    try:
        writer = threading.Thread(target=lambda: plant.write("t1", [(5 * MINUTE, 8.0)]))
        writer.start()
        assert validated.wait(10)
        manager.core.ingest = ingest
        result = {}
        deleter = threading.Thread(target=lambda: result.update(
            record=client.delete_stream(source_id=plant.source, stream_name="t1")))
        deleter.start()
        # The deletion is blocked, waiting for the validated write; new writes are refused.
        import time
        deadline = time.monotonic() + 10
        while manager.lifecycle.active(plant.ref("t1")) is None and time.monotonic() < deadline:
            time.sleep(0.01)
        with pytest.raises(StreamDeleting):
            manager.insert_timeseries_batch(plant.source, {"t1": [(6 * MINUTE, 1.0)]})
        assert deleter.is_alive()
        release.set()
        writer.join(10)
        deleter.join(30)
    finally:
        manager.core.ingest = ingest
        release.set()
    assert result["record"]["status"] == "deleted"
    assert result["record"]["engine_id"] == old
    assert engine_id(manager, plant.ref("t1")) is None
    # The last epoch with the old stream holds the write that raced the block.
    epoch = manager.core.engine.snapshot().epoch
    while engine_id_at(manager, epoch, plant.ref("t1")) is None:
        epoch -= 1
    assert engine_id_at(manager, epoch, plant.ref("t1")) == old
    assert readings(manager.core.engine.snapshot(epoch), plant.ref("t1")) == [1.0, 3.0, 8.0]


STEPS = ("graph", "plan", "retire")


@pytest.mark.parametrize("stop", STEPS)
def test_an_interrupted_deletion_keeps_the_block_across_restart_and_resumes(tmp_path, classes, stop):
    """Fail after each step, restart the server, and let recovery finish."""
    data = tmp_path / "data"
    with epoch_server(data, read_batch_size=1) as (manager, http, client):
        plant = Plant(manager, client, "restart")
        mean = classes.Mean(name="restart-mean", for_each=plant.tanks(), inputs={"turbidity": plant.turbidity()})
        install(manager, mean)
        old = engine_id(manager, plant.ref("t1"))
        failing = {
            "graph": (manager.graph_store, "remove_quads"),
            "plan": (manager.transforms, "submit"),
            "retire": (manager.deletions, "_retire"),
        }[stop]
        original = getattr(*failing)

        def crash(*args, **kwargs):
            raise OSError(f"simulated crash at {stop}")

        setattr(*failing, crash)
        try:
            with pytest.raises(StreamDeletionFailed) as failed:
                client.delete_stream(source_id=plant.source, stream_name="t1", request_id="del-1")
        finally:
            setattr(*failing, original)
        assert failed.value.record["status"] == "failed" and stop in failed.value.record["error"]
        with pytest.raises(StreamDeletingError):
            client.insert_timeseries_batch(plant.source, {"t1": [(9 * MINUTE, 1.0)]}, retry_for=0)
        (listed,) = client.deleted_streams(plant.source)
        assert listed["status"] == "failed"
        with pytest.raises(StreamDeletingError):
            client.register_streams([dict(source_id=plant.source, stream_name="t1")])

    with epoch_server(data, read_batch_size=1) as (manager, http, client):
        plant.manager, plant.client = manager, client
        # Restored before any request: still blocked, still the old stream.
        assert manager.lifecycle.active(plant.ref("t1")).status == "failed"
        with pytest.raises(StreamDeletingError):
            client.insert_timeseries_batch(plant.source, {"t1": [(9 * MINUTE, 1.0)]}, retry_for=0)
        manager.deletions.recover()
        assert manager.lifecycle.active(plant.ref("t1")) is None
        record = manager.lifecycle.get("del-1")
        assert (record.status, record.engine_id) == ("deleted", old)
        assert engine_id(manager, plant.ref("t1")) is None
        assert plant.values(plant.ref("t2")) == [5.0, 7.0]
        # The lost acknowledgment: resending returns the same record.
        assert client.delete_stream(source_id=plant.source, stream_name="t1",
                                    request_id="del-1")["status"] == "deleted"
        # The old request cannot reach the replacement.
        client.register_streams([dict(source_id=plant.source, stream_name="t1", property_uri=f"{plant.ns}p1",
                                      unit=NTU, quantity_kind=TURBIDITY)])
        plant.write("t1", [(0, 42.0)])
        fresh = engine_id(manager, plant.ref("t1"))
        assert client.delete_stream(source_id=plant.source, stream_name="t1",
                                    request_id="del-1")["status"] == "deleted"
        # Resend the old retirement itself, while Escapement still holds
        # its receipt, after history up to now is pruned, and as a request
        # Escapement never saw: each finds the recorded ID gone or returns
        # the old receipt, and changes nothing.
        from dataclasses import replace
        old_record = manager.lifecycle.get("del-1")
        engine = manager.core.engine
        manager.deletions._retire(old_record, 10)
        snapshot = engine.snapshot()
        engine.prune(snapshot.epoch)
        del snapshot
        manager.deletions._retire(old_record, 10)
        manager.deletions._retire(replace(old_record, request_id="forgotten"), 10)
        assert engine_id(manager, plant.ref("t1")) == fresh
        assert plant.values(plant.ref("t1")) == [42.0]
        assert plant.triples(plant.ref("t1"))


def test_cli_previews_asks_again_when_stale_and_lists_deletions(system, monkeypatch):
    from typer.testing import CliRunner
    from acquirium import cli

    manager, client, module = system
    plant = Plant(manager, client, "cli")
    mean = module.Mean(name="cli-mean", for_each=plant.tanks(), inputs={"turbidity": plant.turbidity()})
    install(manager, mean)
    monkeypatch.setattr(cli, "_server_client", lambda *args: client.client)
    runner = CliRunner()

    dry = runner.invoke(cli.app, ["stream", "delete", "t1", "--source", plant.source, "--dry-run"])
    assert dry.exit_code == 0, dry.output
    assert f"Delete stream {plant.source}/t1" in dry.output
    assert "Readings             2 from" in dry.output
    assert f"Keeps              {plant.ns}p1 (plant property" in dry.output
    assert "cli-mean             removed" in dry.output and "retracts 1 range" in dry.output
    verbose = runner.invoke(cli.app, ["stream", "delete", "t1", "--source", plant.source, "--dry-run",
                                      "--verbose"])
    assert "cli-mean / urn:cli#tank1  (removed)" in verbose.output and "urn:cli#tank2" not in verbose.output
    assert "Retract" in verbose.output
    declined = runner.invoke(cli.app, ["stream", "delete", "t1", "--source", plant.source], input="n\n")
    assert declined.exit_code == 0 and "Nothing was deleted." in declined.output
    assert plant.values(plant.ref("t1")) == [1.0, 3.0]

    # The graph changes after the first preview: the new one is shown and asked again.
    previews = []
    preview = client.client.preview_stream_deletion

    def edited_after_first(**name):
        result = preview(**name)
        if not previews:
            client.insert_graph(f"<{plant.ns}tank9> a <{plant.ns}Tank> .", source_id="cli-other")
        previews.append(result)
        return result

    monkeypatch.setattr(client.client, "preview_stream_deletion", edited_after_first)
    deleted = runner.invoke(cli.app, ["stream", "delete", "t1", "--source", plant.source], input="y\ny\n")
    assert deleted.exit_code == 0, deleted.output
    assert "changed since this preview" in deleted.output
    assert deleted.output.count(f"Delete stream {plant.source}/t1") == 2
    assert f"Deleted {plant.source}/t1" in deleted.output
    assert plant.values(plant.ref("t1")) == []

    listed = runner.invoke(cli.app, ["stream", "list", "--deleted", "--source", plant.source])
    assert listed.exit_code == 0 and f"Deleted   {plant.source}/t1" in listed.output
    assert "recreate" in dry.output
    output = output_reference("cli-mean", f"{plant.ns}tank1", "mean")
    refused = runner.invoke(cli.app, ["stream", "delete", output, "--yes"])
    assert refused.exit_code == 1 and "cli-mean" in refused.output

    request_id = client.deleted_streams(plant.source)[0]["request_id"]
    assert f"Deletion request ID: {request_id}" in deleted.stderr
    client.register_streams([dict(source_id=plant.source, stream_name="t1")])
    plant.write("t1", [(0, 42.0)])
    retry = runner.invoke(cli.app, ["stream", "delete", "t1", "--source", plant.source,
                                    "--yes", "--request-id", request_id])
    assert retry.exit_code == 0, retry.output
    assert plant.values(plant.ref("t1")) == [42.0]


def test_listing_shows_failures_with_their_reason():
    from acquirium.views import deleted_streams

    lines = deleted_streams([{"status": "failed", "source_id": "s", "stream_name": "n", "deleted_at": None,
                              "requested_at": "2026-12-17T00:00:00+00:00", "request_id": "r",
                              "error": "Refused: bound", "drivers": [{"name": "plc"}]}])
    assert lines[0].startswith("Failed    s/n") and "drivers=plc" in lines[0]
    assert lines[1].strip() == "error: Refused: bound"


def test_raw_graph_writes_wait_for_retirement_then_can_restore_registration(system):
    manager, client, module = system
    plant = Plant(manager, client, "raw")
    ref = plant.ref("t1")
    exported = Graph()
    for _, s, p, o in manager.graph_store.stream_registration(ref)["remove"]:
        exported.add((s, p, o))
    exported.add((URIRef(f"{plant.ns}unrelated"), RDFS.label, Literal("kept out too")))
    ttl = exported.serialize(format="turtle")
    record = manager.lifecycle.begin(request_id="raw-gate", stream_uri=ref, source_id=plant.source,
                                     stream_name="t1", engine_id=engine_id(manager, ref))
    manager.graph_store.remove_quads(manager.graph_store.stream_registration(ref)["remove"])
    manager._sync_stream_refs_from_graph()
    revision = manager.graph_status()["source_version"]

    with pytest.raises(StreamDeletingError) as refused:
        client.insert_graph(ttl, source_id=plant.source, replace=False)
    assert [s["stream_name"] for s in refused.value.streams] == ["t1"]
    with pytest.raises(StreamDeletingError):
        client.client.sparql_update(
            f"INSERT DATA {{ <{plant.ns}p1> <{HAS_EXTERNAL_REFERENCE}> <{ref}> }}", source_id="plant")
    assert manager.graph_status()["source_version"] == revision
    assert not manager.graph_store.stream_registration(ref)["remove"]
    # Removals and unrelated edits pass.
    client.client.sparql_update(f"DELETE DATA {{ <{ref}> <urn:x> 1 }}", source_id=plant.source)
    client.insert_graph(f"<{plant.ns}other> <{RDFS.label}> 'other' .", source_id="plant", replace=False)

    client.delete_stream(source_id=plant.source, stream_name="t1", request_id=record.request_id)
    client.insert_graph(ttl, source_id=plant.source, replace=False)
    assert manager.graph_store.stream_registration(ref)["remove"]
    client.delete_stream(source_id=plant.source, stream_name="t1", request_id=record.request_id)
    assert manager.graph_store.stream_registration(ref)["remove"]


@pytest.mark.parametrize("failed", [False, True])
def test_recovery_rechecks_the_gate_after_a_retry_finishes(system, monkeypatch, failed):
    """Recovery lists a pending idle stream, then a retry replaces it before the lock."""
    manager, client, _ = system
    target = dict(source_id=f"recovery-{failed}", stream_name="idle")
    client.register_streams([target])
    ref = str(compute_stream_uri(target["source_id"], "idle"))
    lifecycle = manager.lifecycle
    old = lifecycle.begin(**target, stream_uri=ref, engine_id=None, request_id=f"old-{failed}")
    if failed:
        old = lifecycle.update(old, status="failed", error="interrupted")
    pending = lifecycle.unfinished

    def retry_between_listing_and_lock():
        records = pending()
        client.delete_stream(**target, request_id=old.request_id)
        client.register_streams([target])
        client.insert_timeseries_batch(target["source_id"], {"idle": [(0, 99.0)]})
        return records

    monkeypatch.setattr(lifecycle, "unfinished", retry_between_listing_and_lock)
    manager.deletions.recover()
    assert lifecycle.active(ref) is None
    assert lifecycle.get(old.request_id).status == "deleted"
    assert readings(manager.core.engine.snapshot(), ref) == [99.0]


def test_confirmation_of_idle_stream_does_not_authorize_another_stream(system):
    """An unwritten stream has no numeric identity yet."""
    manager, client, module = system
    plant = Plant(manager, client, "confirmation", write=False)
    plant.write("t2", [(0, 99.0)])
    preview = client.preview_stream_deletion(source_id=plant.source, stream_name="t1")
    assert preview["stream"]["engine_id"] is None
    with pytest.raises(StreamIdentityChanged):
        client.delete_stream(source_id=plant.source, stream_name="t2", expect=preview["expect"])
    assert plant.values(plant.ref("t2")) == [99.0]


def test_second_delete_request_cannot_retire_replacement_after_restart(tmp_path):
    """Both IDs that received the same deletion must follow its old identity."""
    with epoch_server(tmp_path) as (manager, http, client):
        plant = Plant(manager, client, "duplicate")
        target = dict(source_id=plant.source, stream_name="t1")
        manager.lifecycle.begin(**target, stream_uri=plant.ref("t1"), request_id="first",
                                engine_id=engine_id(manager, plant.ref("t1")))
        first = client.delete_stream(**target, request_id="second")
        assert first["request_id"] == "first"
        client.register_streams([dict(**target, property_uri=f"{plant.ns}p1")])
        plant.write("t1", [(0, 99.0)])
    with epoch_server(tmp_path) as (manager, http, client):
        plant.manager, plant.client = manager, client
        retry = client.delete_stream(**target, request_id="second")
        assert retry == first
        assert plant.values(plant.ref("t1")) == [99.0]


def test_deletion_preview_retries_a_plan_change_before_compilation(system, monkeypatch):
    """Return the identity of the same plan the deletion estimate used."""
    manager, client, module = system
    plant = Plant(manager, client, "estimate-deletion")
    spread = module.Spread(name="estimate-spread", inputs={"turbidity": plant.turbidity()})
    compile_graph = manager.transforms.preview_graph

    def racing_preview(staged, *, removing):
        monkeypatch.setattr(manager.transforms, "preview_graph", compile_graph)
        install(manager, spread)
        return compile_graph(staged, removing=removing)

    monkeypatch.setattr(manager.transforms, "preview_graph", racing_preview)
    preview = client.preview_stream_deletion(source_id=plant.source, stream_name="t1")
    assert preview["expect"]["plan"] == manager.transforms.state["digest"]
    assert any(item["name"] == spread.name for item in preview["transforms"])


def test_empty_request_id_cannot_become_a_fresh_lifecycle_operation(system):
    """An explicit retry key must never silently turn into a new UUID."""
    manager, client, _ = system
    plant = Plant(manager, client, "empty-id")
    target = dict(source_id=plant.source, stream_name="t1")
    before = plant.values(plant.ref("t1"))
    with pytest.raises(HTTPError) as refused:
        client.delete_stream(**target, request_id="")
    assert refused.value.response.status_code == 422
    assert plant.values(plant.ref("t1")) == before
    assert client.delete_stream(**target)["status"] == "deleted"


def test_restart_recovers_block_and_retry_alias_on_each_ledger(experiment_ledger):
    from acquirium.Storage.stream_lifecycle import StreamLifecycle

    lifecycle = StreamLifecycle(experiment_ledger)
    record = lifecycle.begin(request_id="original", stream_uri="urn:blocked", source_id="site",
                             stream_name="probe", engine_id=7)
    lifecycle.remember("joined", record)
    reopened = StreamLifecycle(experiment_ledger)
    assert reopened.get("joined") == record
    with pytest.raises(StreamDeleting):
        with reopened.admitting(["urn:blocked", "urn:other"]):
            pytest.fail("admitted a request containing a blocked stream")

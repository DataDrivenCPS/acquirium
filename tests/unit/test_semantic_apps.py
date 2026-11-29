from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from tests import app_calculations
from tests.app_helpers import captured, declaration as App, stream_input
from tests.epoch_helpers import epoch_server, plan, value

from acquirium.app_spec import Rolling
from acquirium.apps import Apps, Declaration, Output, Selection, output_query, output_reference
from acquirium.Server.manager import Manager
from acquirium.internals.models import compute_stream_uri


def test_list_settles_pending_removal_before_selecting_app_names(tmp_path):
    # In-memory declarations still list the app. The published plan has removed it.
    core, graph = Mock(), Mock()
    core.engine.snapshot.return_value.epoch = 2
    core.engine.snapshot.return_value.plan.return_value = {"templates": [], "instances": [], "bindings": []}
    core.engine.epochs_of.return_value = [2]
    graph.project_app_sources.return_value = (1, 2)
    apps = Apps(core, graph, tmp_path)
    apps.state["apps"] = {"removed": {}}
    apps._pending = (object(), 1)

    assert apps.list() == []
    core.engine.snapshot.assert_called_once_with()
    core.wait.assert_not_called()


@pytest.fixture(scope="module")
def system(tmp_path_factory):
    with epoch_server(tmp_path_factory.mktemp("semantic-core")) as server:
        yield server


def register(system, source):
    """Register a numeric temperature probe and return its stream URI."""
    _, _, client = system
    client.register_streams(
        [
            dict(
                source_id=source,
                stream_name="temperature",
                value_kind="numeric",
                property_uri=f"urn:{source}:point",
                unit="http://qudt.org/vocab/unit/DEG_F",
            )
        ]
    )
    return str(compute_stream_uri(source, "temperature"))


def mean(name, stream, group="urn:tank"):
    """Declare a mean over one stream in a fixed group."""
    return App(
        name,
        {
            "input": Selection(
                f"SELECT ?stream ?group WHERE {{ BIND(<{stream}> AS ?stream) BIND(<{group}> AS ?group) }}"
            )
        },
        {"mean": Output()},
        captured(app_calculations.__file__, "mean"),
    )


def outputs_of(app, port, **options):
    """Select another app's port by query, in that app's groups unless ``group=None``."""
    return Selection(output_query(app.name, port), depends_on=(app.name,), view="stored", **options)


def deploy(client, *apps):
    """Deploy declarations together through the HTTP API and return their inspections."""
    return client.client.deploy_apps([app.to_dict() for app in apps])["apps"]


def test_python_chain_repairs_history_and_recovers_without_source_files(tmp_path):
    from pathlib import Path

    import acquirium as aq
    from examples.transformation import temperature_conversion

    data = tmp_path / "server"
    module = tmp_path / "temperature_conversion.py"
    module.write_bytes(Path(temperature_conversion.__file__).read_bytes())
    downstream = tmp_path / "downstream.py"
    downstream.write_text(
        'def read(frame, context):\n'
        '    assert context["group"] == frame["temperature"][0]\n'
        '    return {"double": 2 * frame["value"][0]}\n',
        encoding="utf-8",
    )

    def write(value):
        """Publish a reading at the test timestamp."""
        receipt, = client.insert_timeseries("conversion", "temperature", [(1000, value)])["receipts"]
        return client.wait(receipt)["epoch"]

    def read(uri, *, epoch=None):
        """Read one worker output at the current or a pinned epoch."""
        return client.stream(uri).dataframe(epoch=epoch)["value"].to_list()

    def running(app, path, entrypoint):
        """Compile ``app`` but run ``entrypoint`` from the copied file at ``path``."""
        return Declaration.from_dict({**app.to_dict(), "function": captured(path, entrypoint).to_dict()})

    with epoch_server(data) as system:
        manager, _, client = system
        ref = register(system, "conversion")
        point = "urn:conversion:point"
        # The example's App is grouped by measurement, so its output is keyed by the point.
        example = temperature_conversion.fahrenheit_to_celsius(client, {})
        declaration = running(example, module, "convert")
        output = output_reference(declaration.name, point, "celsius")
        assert client.preview(example)[0]["within_limits"]
        assert not list((data / "app-functions").iterdir())

        # A second app reads the conversion's output from the point it was grouped by.
        celsius = (client.query().measurement(alias="temperature", unit="http://qudt.org/vocab/unit/DEG_F")
                   .measurement(frm="temperature", alias="celsius", app=example.name, port="celsius"))
        chained = running(aq.App(name="double-celsius", group="temperature", inputs={"celsius": celsius},
                                 outputs={"double": aq.Output()}, function=temperature_conversion.convert,
                                 window=aq.Pointwise()), downstream, "read")
        chained_output = output_reference(chained.name, point, "double")
        # Alone it fails, since the app it reads is not deployed; together they deploy in order.
        with pytest.raises(Exception, match="not deployed"):
            deploy(client, chained)
        first, second = deploy(client, declaration, chained)
        assert first["status"] == "active" and second["matches"] == {"celsius": 1}
        original_epoch = write(68)
        assert read(output) == [20]
        assert read(chained_output) == [40]
        write(86)
        assert read(output) == [30]
        assert read(chained_output) == [60]

        # Deleting the probe reading retracts both current outputs and keeps the earlier epoch.
        client.wait(client.delete_timeseries("conversion", "temperature", [1000]))
        assert read(output) == read(chained_output) == []
        assert read(output, epoch=original_epoch) == [20]
        published = client.engine_snapshot()

        # Only the active engine plan should be needed to rebuild this graph
        # and run the captured Python module after restarting.
        assert not (data / "apps.json").exists()
        module.rename(module.with_suffix(".removed"))
        downstream.rename(downstream.with_suffix(".removed"))
        for artifact in (data / "app-functions").glob("*.py"):
            artifact.rename(artifact.with_suffix(".removed"))
        manager.graph_store.clear_graphs([manager.graph_store.source_graph_uri(f"derived:{declaration.name}")])
    with epoch_server(data) as (manager, _, client):
        recovered = client.engine_snapshot()
        assert (recovered["epoch"], recovered["plan"]) == (published["epoch"], published["plan"])
        assert manager.graph_store.data_graph(f"derived:{declaration.name}")
        assert client.inspect_app(declaration.name)["app"]["status"] == "active"
        assert read(output) == read(chained_output) == []
        assert read(output, epoch=original_epoch) == [20]
        write(104)
        assert read(output) == [40]
        assert read(chained_output) == [80]
        manager.remove_apps([chained.name])
        assert read(chained_output) == []
        assert read(output) == [40]


def test_reading_graph_status_delivers_experiment_metadata_and_refreshes_apps(system):
    manager, _, _ = system
    experiments = manager.experiments
    # Declare a Study output and start a run. The app looks for streams owned by that run.
    study = experiments.define("app-membership")
    variable = experiments.declare(study["template_id"], "level", "output", "timeseries", {})
    run = experiments.start(study["template_id"], {})["run_id"]
    name = "experiment-membership"
    declaration = App(
        name,
        {"input": Selection(
            f'SELECT ?stream WHERE {{ ?stream <urn:acquirium#sourceId> "experiment/{run}" . }}',
            group=None,
        )},
        {"mean": Output()},
        captured(app_calculations.__file__, "mean"),
    )
    manager.deploy_apps([declaration])
    assert manager.apps.inspect(name)["operators"] == []
    # Recording the first sample creates a stream. Deliver its metadata so the app can bind it.
    when = datetime(2026, 1, 1, tzinfo=timezone.utc)
    experiments.record_batch(run, [{
        "form": "samples", "variable_id": variable["variable_id"], "samples": [(when, 12.0)],
    }])
    manager.graph_status()
    from acquirium.core import time_ns

    output = output_reference(name, name, "mean")
    assert len(manager.apps.inspect(name)["operators"]) == 1
    assert value(manager.core.engine.snapshot(), output, time_ns(when)) == 12.0

    # Deleting the run removes the binding and retracts its calculated value.
    experiments.finish(run, "succeeded")
    experiments.delete_runs([run])
    assert manager.apps.inspect(name)["operators"] == []
    assert value(manager.core.engine.snapshot(), output, time_ns(when)) is None
    manager.remove_apps([name])


def test_experiment_metadata_retries_app_refresh_after_delivery(system, monkeypatch):
    manager, _, _ = system
    experiments = manager.experiments
    manager.deploy_apps([mean("retry-experiment-app", "urn:never-recorded")])
    experiments.define("retry-app-refresh")
    install = manager.apps._install
    with monkeypatch.context() as patch:
        def fail_install(*args):
            raise ValueError("temporary app compilation failure")

        patch.setattr(manager.apps, "_install", fail_install)
        with pytest.raises(ValueError, match="temporary app compilation failure"):
            experiments.sync_metadata_graph()
    # Delivery was already acknowledged, but the next sync still retries apps.
    with manager.ledger._own_conn() as conn:
        assert conn.execute("SELECT count(*) FROM experiment_metadata_outbox").fetchone()[0] == 0
    calls = []
    monkeypatch.setattr(manager.apps, "_install", lambda declarations: (calls.append(True), install(declarations)))
    experiments.sync_metadata_graph()
    assert calls == [True]
    manager.remove_apps(["retry-experiment-app"])


def test_app_declaration_rejects_unknown_fields():
    definition = mean("invalid-app", "urn:invalid:temperature").to_dict()
    definition["lookback"] = "all"
    with pytest.raises(ValueError, match="app fields must be"):
        Declaration.from_dict(definition)


def test_asynchronous_app_publishes_with_its_readers_without_delaying_writes(tmp_path):
    import time

    started = tmp_path / "refresh-started"
    released = tmp_path / "refresh-released"
    module = tmp_path / "fit.py"
    module.write_text(
        "import time\n"
        "from pathlib import Path\n"
        "def fit(frame, context):\n"
        '    if frame["value"][0] == 4:\n'
        f"        Path({str(started)!r}).touch()\n"
        "        deadline = time.monotonic() + 30\n"
        f"        while not Path({str(released)!r}).exists():\n"
        "            if time.monotonic() >= deadline:\n"
        '                raise RuntimeError("test did not release the refresh")\n'
        "            time.sleep(0.01)\n"
        '    return {"mean": frame["value"][0]}\n'
    )

    def wait_until(condition):
        """Wait for an observable refresh milestone in the worker or server."""
        deadline = time.monotonic() + 15
        while not condition():
            assert time.monotonic() < deadline, "timed out waiting for the app refresh"
            time.sleep(0.02)

    timestamp = 1_000_000_000
    score_time = 1_500_000_000
    directory = tmp_path / "data"
    with epoch_server(directory) as system:
        manager, http, client = system
        # Train an asynchronous fit. A synchronous scorer adds the fit within
        # its one-second lookback to each half-second's measurement.
        fit = App("fit", mean("fit", register(system, "train")).inputs, {"mean": Output()},
                  captured(module, "fit"), freshness="asynchronous")
        scorer = App(
            "score",
            {**mean("score", register(system, "measure")).inputs, "fit": outputs_of(fit, "mean")},
            {"total": Output()},
            captured(app_calculations.__file__, "total"),
            Rolling(lookback="1s", step="500ms"),
        )
        fit_ref = output_reference(fit.name, "urn:tank", "mean")
        score_ref = output_reference(scorer.name, "urn:tank", "total")

        invalid = http.post("/apps", json={"apps": [{**fit.to_dict(), "freshness": "background"}]})
        assert invalid.status_code == 400 and "app freshness" in invalid.text
        assert manager.apps.preview([fit])[0]["freshness"] == "asynchronous"
        assert deploy(client, fit)[0]["freshness"] == "asynchronous"
        assert deploy(client, scorer)[0]["freshness"] == "synchronous"

        client.insert_timeseries("train", "temperature", [(timestamp, 2)])
        wait_until(lambda: value(manager.core.engine.snapshot(), fit_ref, timestamp) == 2)

        try:
            # Block the second fit in its worker. The correction and a new
            # measurement can still publish while the scorer reads the old fit.
            receipt, = client.insert_timeseries("train", "temperature", [(timestamp, 4)], wait=5)["receipts"]
            assert receipt["published"]
            wait_until(started.exists)
            status = client.inspect_app(fit.name)["app"]
            assert status["status"] == "refreshing" and status["stale"] and status["error"] is None
            assert {item["reason"] for item in status["failures"].values()} == {"refreshing"}

            receipt, = client.insert_timeseries("measure", "temperature", [(score_time, 5)], wait=5)["receipts"]
            assert receipt["published"]
            during_refresh = manager.core.engine.snapshot(client.wait(receipt)["epoch"])
            assert value(during_refresh, fit_ref, timestamp) == 2
            assert value(during_refresh, score_ref, score_time) == 7
        finally:
            released.touch()

        # The completed fit and the repaired score are visible at the same epoch.
        wait_until(lambda: client.inspect_app(fit.name)["app"]["status"] == "active")
        refreshed = manager.core.engine.snapshot()
        assert value(refreshed, fit_ref, timestamp) == 4
        assert value(refreshed, score_ref, score_time) == 9
        del during_refresh, refreshed  # Release the store before reopening it.

    with epoch_server(directory) as (manager, _, client):
        # After restart the fit remains asynchronous and still repairs the scorer.
        assert client.inspect_app(fit.name)["app"]["freshness"] == "asynchronous"
        client.insert_timeseries("train", "temperature", [(timestamp, 6)])
        wait_until(lambda: value(manager.core.engine.snapshot(), score_ref, score_time) == 11)


def test_python_redeployment_uses_the_declared_source_bytes(system, tmp_path):
    manager, _, _ = system
    ref = register(system, "content-hash")
    module = tmp_path / "calculation.py"
    source = ('def calculate(frame, context):\n'
              '    return {"mean": frame["value"][0] * 2}\n')
    module.write_text(source)
    base = mean("content-hash-app", ref)

    def app(path=module):
        return App(base.name, base.inputs, base.outputs, captured(path, "calculate"))

    def write(value, request_id):
        receipt = manager.insert_timeseries(source_id="content-hash", stream_name="temperature",
            rows=[(1000, value)], request_id=request_id).receipt
        return manager.core.wait(receipt)

    manager.deploy_apps([app()])
    original = manager.apps.inspect(base.name)["operators"][0]
    output = output_reference(base.name, "urn:tank", "mean")
    assert value(write(10, "initial"), output, 1000) == 20
    declaration = app()
    new_source = source.replace("* 2", "* 3")
    module.write_text(new_source)
    # Editing a file cannot change the active deployment.
    assert value(write(20, "old-code"), output, 1000) == 40
    edited = app()
    # A new declaration requires the bytes it named until they are retained.
    module.write_text("# edited after declaration\n")
    with pytest.raises(ValueError, match="changed since"):
        manager.deploy_apps([edited])
    module.unlink()
    with pytest.raises(ValueError, match="cannot read"):
        manager.deploy_apps([edited])
    assert manager.apps.inspect(base.name)["operators"][0]["version"] == original["version"]
    module.write_text(new_source)
    manager.deploy_apps([edited])
    updated = manager.apps.inspect(base.name)["operators"][0]
    assert updated["version"] != original["version"]
    assert value(manager.core.engine.snapshot(), output, 1000) == 60
    # The same bytes in another file are the same calculation.
    same_content = tmp_path / "same.py"
    same_content.write_bytes(module.read_bytes())
    manager.deploy_apps([app(same_content)])
    assert manager.apps.inspect(base.name)["operators"][0]["version"] == updated["version"]
    # An older declaration still identifies its stored bytes, even after editing.
    manager.deploy_apps([declaration])
    assert value(manager.core.engine.snapshot(), output, 1000) == 40
    module.unlink()
    same_content.unlink()
    assert value(write(30, "removed-file"), output, 1000) == 60
    manager.remove_apps([base.name])


def test_python_apps_isolate_captured_helpers_and_can_redeploy_stale_runtime(tmp_path, monkeypatch):
    from contextlib import closing
    from rdflib import Graph

    from acquirium import apps as compiler
    from acquirium.Storage import graph_store
    from acquirium.StreamMetadata import _build_stream_triples

    monkeypatch.setattr(graph_store, "BUNDLED_FILES", ())
    monkeypatch.setattr(Manager, "_build_embedding_indexes", lambda self: None)
    source = "helper-source"
    ref = str(compute_stream_uri(source, "reading"))
    # Two copies of one calculation, each beside its own helper module of
    # the same name: each app captures the helper next to its file.
    calculations = {}
    for name, gain in (("left", 2), ("right", 3)):
        directory = tmp_path / name
        directory.mkdir()
        (directory / "calculation.py").write_text(
            "from calculation_gain import GAIN\n"
            "def measure(frame, context):\n"
            "    import calculation_gain\n"
            "    assert GAIN == calculation_gain.GAIN\n"
            "    return {'out': frame['value'][0] * GAIN}\n",
        )
        (directory / "calculation_gain.py").write_text(f"GAIN = {gain}\n")
        calculations[name] = directory / "calculation.py"
    data = tmp_path / "data"

    def declaration(name):
        return App(name, {"raw": stream_input(ref)}, {"out": Output()}, captured(calculations[name], "measure"))

    def write(manager, when, reading):
        receipt = manager.insert_timeseries(
            source_id=source, stream_name="reading", rows=[(when, reading)],
        ).receipt
        return manager.core.wait(receipt)

    def output(snapshot, name, when):
        return value(snapshot, output_reference(name, name, "out"), when)

    with closing(Manager(data_dir=data, exact_only=True, engine_workers=1)) as manager:
        manager.recover_apps()
        graph = Graph()
        _build_stream_triples(graph, dict(source_id=source, stream_name="reading", value_kind="numeric"),
                              {}, {}, lambda *_: True)
        manager.insert_graph(graph.serialize(format="nt"), format="nt", source_id=source)
        manager.deploy_apps([declaration("left"), declaration("right")])
        snapshot = write(manager, 1000, 10)
        assert (output(snapshot, "left", 1000), output(snapshot, "right", 1000)) == (20., 30.)
        del snapshot
        assert not list((data / "app-functions").glob("aq_app_*.py"))

    # Changing a helper on disk and restarting still uses each captured helper.
    (tmp_path / "left" / "calculation_gain.py").write_text("GAIN = 4\n")
    right = declaration("right")
    with closing(Manager(data_dir=data, exact_only=True, engine_workers=1)) as manager:
        manager.recover_apps()
        snapshot = write(manager, 2000, 10)
        assert (output(snapshot, "left", 2000), output(snapshot, "right", 2000)) == (20., 30.)
        del snapshot
        # Declaring the app again captures the edited helper.
        manager.deploy_apps([declaration("left")])
        snapshot = manager.core.engine.snapshot()
        assert (output(snapshot, "left", 2000), output(snapshot, "right", 2000)) == (40., 30.)
        del snapshot

        # Simulate an artifact compiled with an earlier adapter. Explicit
        # redeploy of exactly the same declaration refreshes the contract.
        runtime = compiler.runtime_manifest
        with monkeypatch.context() as patch:
            patch.setattr(compiler, "runtime_manifest", lambda deps: {**runtime(deps), "adapter": "older"})
            failed, = manager.deploy_apps([right])
        assert failed["status"] == "failed"
        assert "redeploy the app" in failed["error"]
        assert manager.deploy_apps([right])[0]["status"] == "active"
        assert output(manager.core.engine.snapshot(), "right", 2000) == 30.


def test_invalid_cycle_keeps_the_previous_plan_and_projection(system):
    manager, http, client = system
    name, group = "invalid-cycle", "urn:tank"
    reference = output_reference(name, group, "mean")
    previous = manager.core.engine.snapshot().plan()
    declaration = mean(name, reference, group)
    response = http.post("/apps", json={"apps": [declaration.to_dict()]})
    assert response.status_code == 400
    assert manager.core.engine.snapshot().plan() == previous
    assert not list(manager.graph_store.data_graph(f"derived:{name}"))


def test_activation_failure_and_later_writes_can_be_retried_across_restart(tmp_path, caplog):
    import logging
    import time

    flag = tmp_path / "fail"
    module = tmp_path / "calculation.py"
    module.write_text(
        "from pathlib import Path\n"
        "def calculate(frame, context):\n"
        f"    if Path({str(flag)!r}).exists():\n"
        '        raise RuntimeError("sensor offline")\n'
        '    return {"mean": frame["value"][0]}\n'
    )

    def retry(manager, request_id):
        """Retry without another reading and wait for the repaired app to become active."""
        manager.core.wait(manager.core.engine.retry(request_id))
        deadline = time.monotonic() + 10
        while manager.apps.inspect(declaration.name)["status"] != "active":
            assert time.monotonic() < deadline
            time.sleep(0.01)
        return manager.core.engine.snapshot()

    with caplog.at_level(logging.ERROR, logger="acquirium.manager"):
        with epoch_server(tmp_path / "data") as system:
            manager, _, client = system
            ref = register(system, "halted")
            template = mean("halted-app", ref)
            declaration = App(template.name, template.inputs, template.outputs, captured(module, "calculate"))
            output = output_reference(declaration.name, "urn:tank", "mean")

            # Existing history makes the worker fail during activation. The app is
            # still installed and an unchanged refresh does not resubmit its plan.
            client.insert_timeseries("halted", "temperature", [(1000, 10)])
            flag.touch()
            failed, = deploy(client, declaration)
            assert failed["status"] == "failed" and "sensor offline" in failed["error"]
            assert any(row["annotations"]["app"] == declaration.to_dict() for row in manager.core.plan_at()["templates"])
            accepted = manager.core.engine.status()["accepted"]
            manager.apps.refresh()
            assert manager.core.engine.status()["accepted"] == accepted
            flag.unlink()
            assert value(retry(manager, "retry-activation"), output, 1000) == 10

            # Once active, another failure leaves the earlier output intact and
            # still allows both new source readings to publish.
            flag.touch()
            client.insert_timeseries("halted", "temperature", [(2000, 20)])
            receipt, = client.insert_timeseries("halted", "temperature", [(3000, 30)])["receipts"]
            assert receipt["published"]
            snapshot = manager.core.engine.snapshot()
            assert value(snapshot, output, 1000) == 10
            assert value(snapshot, output, 2000) is None
            assert value(snapshot, ref, 3000) == 30
            assert manager.apps.inspect(declaration.name)["status"] == "failed"
            status = manager.core.engine.status()
            assert status["fault"] is None and status["pending"] == 0
            del snapshot
            caplog.clear()
        assert not [r for r in caplog.records if r.name == "acquirium.manager" and r.levelno >= logging.ERROR]

    # The saved status survives restart. Retry still uses the captured source.
    flag.unlink()
    module.unlink()
    with epoch_server(tmp_path / "data") as (manager, _, _):
        assert manager.apps.inspect(declaration.name)["status"] == "failed"
        snapshot = retry(manager, "retry-after-restart")
        assert [value(snapshot, output, time) for time in (1000, 2000, 3000)] == [10, 20, 30]
        assert manager.core.engine.status()["pending"] == 0
        del snapshot


def test_closing_reports_work_left_by_a_drain_timeout(caplog):
    import logging
    from types import SimpleNamespace

    closed = []
    manager = Manager.__new__(Manager)
    manager.drain_timeout = 0.5
    manager.ledger = SimpleNamespace(close=lambda: closed.append("ledger"))
    manager.graph_store = SimpleNamespace(close=lambda: closed.append("graph"))
    manager.core = SimpleNamespace(
        close=lambda timeout: closed.append(("engine", timeout)) and False,
        engine=SimpleNamespace(status=lambda: {"pending": 3}),
    )
    with caplog.at_level(logging.WARNING, logger="acquirium.manager"):
        manager.close()
    assert closed == ["ledger", ("engine", 0.5), "graph"]
    assert [r.getMessage() for r in caplog.records] == [
        "Manager.close: Escapement did not drain within 0.5s; leaving 3 "
        "pending request(s) for the next start"
    ]


def test_group_output_links_are_owned_and_removed_with_membership(system):
    from acquirium.internals.internals_namespaces import S223
    from rdflib import URIRef

    manager, _, client = system
    ref = register(system, "attached")
    manager.insert_graph(
        f"<{ref}> <urn:group> <urn:attached:tank> .", source_id="attached-layout"
    )
    declaration = App(
        "attached-mean",
        {
            "input": Selection(
                f"SELECT ?stream ?group WHERE {{ VALUES ?stream {{ <{ref}> }} "
                "?stream <urn:group> ?group }"
            )
        },
        {"mean": Output()},
        captured(app_calculations.__file__, "mean"),
        attach="entity",
    )
    deploy(client, declaration)
    output = output_reference(declaration.name, "urn:attached:tank", "mean")
    graph = manager.graph_store.data_graph("derived:attached-mean")
    assert (
        URIRef("urn:attached:tank"),
        S223.hasProperty,
        URIRef(f"{output}__point"),
    ) in graph
    client.insert_timeseries("attached", "temperature", [(1000, 32)])
    assert client.stream(output).dataframe()["value"].to_list() == [32]

    # Moving the probe moves both the derived property's link and its reading.
    moved = "urn:attached:new-tank"
    new_output = output_reference(declaration.name, moved, "mean")
    client.insert_graph(f"<{ref}> <urn:group> <{moved}> .", source_id="attached-layout", replace=True)
    graph = manager.graph_store.data_graph("derived:attached-mean")
    assert list(graph.subject_objects(S223.hasProperty)) == [(URIRef(moved), URIRef(f"{new_output}__point"))]
    assert client.stream(output).dataframe().is_empty()
    assert client.stream(new_output).dataframe()["value"].to_list() == [32]

    client.insert_graph("", source_id="attached-layout", replace=True)
    assert not list(manager.graph_store.data_graph("derived:attached-mean"))
    assert client.inspect_app(declaration.name)["app"]["operators"] == []
    assert client.stream(new_output).dataframe().is_empty()
    # The app owns only its derived links, not the stream registration graph.
    assert ref in str(
        client.query().measurement(unit="http://qudt.org/vocab/unit/DEG_F").execute()
    )
    client.remove(declaration.name)


def test_output_attachment_rejects_literal_groups_without_changing_active_plan(system):
    manager, http, client = system
    ref = register(system, "literal-group")
    declaration = App(
        "invalid-attachment",
        {
            "input": Selection(
                f'SELECT ?stream ?group WHERE {{ BIND(<{ref}> AS ?stream) BIND("tank" AS ?group) }}'
            )
        },
        {"mean": Output()},
        captured(app_calculations.__file__, "mean"),
        attach="entity",
    )
    previous = manager.core.engine.snapshot().plan()
    response = http.post("/apps", json={"apps": [declaration.to_dict()]})
    assert response.status_code == 400
    assert "must be a URI" in response.text
    assert manager.core.engine.snapshot().plan() == previous
    assert not list(manager.graph_store.data_graph(f"derived:{declaration.name}"))


def test_output_queries_chain_by_port_combine_groups_and_guard_dependencies(system):
    from acquirium.internals.internals_namespaces import OUTPUT_PORT
    from rdflib import Literal, URIRef
    from rdflib.namespace import XSD

    manager, http, client = system
    ref = register(system, "ports")
    first = mean("ports-first", ref)

    def downstream(name, **options):
        return App(name, {"mean": outputs_of(first, "mean", **options)}, {"mean": Output()},
                   captured(app_calculations.__file__, "mean"))

    response = http.post("/apps", json={"apps": [downstream("ports-early").to_dict()]})
    assert response.status_code == 400
    assert "not deployed" in response.text

    deploy(client, first)
    point = URIRef(f"{output_reference(first.name, 'urn:tank', 'mean')}__point")
    graph = manager.graph_store.data_graph(f"derived:{first.name}")
    assert (point, OUTPUT_PORT, Literal("mean", datatype=XSD.string)) in graph

    same, combined = deploy(client, downstream("ports-same"), downstream("ports-combined", group=None))
    assert same["matches"] == {"mean": 1} and not same["warnings"]
    snapshot = manager.core.wait(
        manager.insert_timeseries(
            source_id="ports", stream_name="temperature", rows=[(5000, 7)], request_id="one"
        ).receipt
    )
    # Grouping by the output group keeps the upstream group; no group gives the app one.
    assert value(snapshot, output_reference("ports-same", "urn:tank", "mean"), 5000) == 7
    assert value(snapshot, output_reference("ports-combined", "ports-combined", "mean"), 5000) == 7
    assert combined["matches"] == {"mean": 1}

    # An app that others read cannot be removed alone.
    with pytest.raises(ValueError, match="not deployed"):
        manager.remove_apps([first.name])
    assert manager.apps.inspect(first.name)["status"] == "active"
    manager.remove_apps(["ports-same", "ports-combined", first.name])

    empty = App("ports-empty", {"input": Selection("SELECT ?stream ?group WHERE { FILTER(false) }")},
                {"mean": Output()}, first.function)
    state, = deploy(client, empty)
    assert state["warnings"] == ["input 'input' matches no streams"]
    manager.remove_apps([empty.name])


def test_explicit_output_chain_compiles_when_its_first_source_appears(source_graph, tmp_path):
    apps = Apps(Mock(), source_graph, tmp_path)
    calculation = captured(app_calculations.__file__, "mean")
    selection = Selection(
        "SELECT ?stream WHERE { ?stream a <urn:chain:source> . }", group=None,
    )
    declarations = {}
    # Reverse the names so compilation must follow the links, not name order.
    for number in reversed(range(10)):
        name = f"chain-{number}"
        app = App(name, {"input": selection}, {"mean": Output()}, calculation)
        declarations[name] = app.to_dict()
        selection = Selection(output_query(name, "mean"), group="group", upstream=name, upstream_port="mean")

    assert not apps._candidate(declarations)[0]["instances"]
    source_graph.insert_graph(
        "<urn:chain:raw> a <urn:chain:source> .", format="turtle",
        graph_uri=source_graph.source_graph_uri("chain-test"),
    )
    plan, _, _ = apps._candidate(declarations)
    assert [instance["template"] for instance in plan["instances"]] == sorted(declarations)
    assert [binding["stream"] for binding in plan["bindings"]] == [
        output_reference(f"chain-{number}", "chain-9", "mean") for number in range(1, 10)
    ] + ["urn:chain:raw"]

    declarations["chain-9"] = App("chain-9", {"input": selection}, {"mean": Output()}, calculation).to_dict()
    with pytest.raises(ValueError, match="app dependency cycle"):
        apps._candidate(declarations)


def test_parameters_are_constants_with_per_group_overrides(system, tmp_path):
    manager, http, client = system
    ref = register(system, "parameters")
    manager.core.wait(manager.insert_timeseries(
        source_id="parameters", stream_name="temperature", rows=[(5000, 12)], request_id="parameters",
    ).receipt)
    module = tmp_path / "scaled.py"
    module.write_text(
        "def scaled(frame, context):\n"
        "    assert set(context) == {'output_time', 'window_start', 'window_end', 'group', 'parameters'}\n"
        "    return {'mean': frame['value'][0] * context['parameters']['scale']}\n"
    )
    query = f"SELECT ?stream ?group WHERE {{ BIND(<{ref}> AS ?stream) VALUES ?group {{ <urn:a> <urn:b> }} }}"

    def scaled(**options):
        return App("parameters", {"input": Selection(query)}, {"mean": Output()}, captured(module, "scaled"),
                   **options)

    # Every group gets the constants; a group listed in group_parameters
    # overrides them.
    a, b = (output_reference("parameters", group, "mean") for group in ("urn:a", "urn:b"))
    state, = deploy(client, scaled(parameters={"scale": 2}, group_parameters={"urn:b": {"scale": 3}}))
    assert sorted(operator["parameters"]["scale"] for operator in state["operators"]) == [2, 3]
    snapshot = manager.core.engine.snapshot()
    assert (value(snapshot, a, 5000), value(snapshot, b, 5000)) == (24, 36)
    # A parameter is part of the operator's definition, so only the changed
    # group gets a new version and recalculates.
    versions = {operator["id"]: operator["version"] for operator in state["operators"]}
    state, = deploy(client, scaled(parameters={"scale": 2}, group_parameters={"urn:b": {"scale": 4}}))
    changed = {operator["id"]: operator["version"] for operator in state["operators"]}
    assert sum(versions[key] != changed[key] for key in versions) == 1
    assert value(manager.core.engine.snapshot(), b, 5000) == 48
    with pytest.raises(ValueError, match="must be JSON"):
        scaled(parameters={"scale": float("nan")}).to_dict()
    manager.remove_apps(["parameters"])


@pytest.mark.parametrize(("grouping", "sequential"), [
    pytest.param("tank", False, id="entity"),
    pytest.param("stream", False, id="stream"),
    pytest.param(None, True, id="all-sequential"),
])
def test_context_names_the_group(system, tmp_path, grouping, sequential):
    manager, _, client = system
    source = f"group-context-{grouping or 'all'}"
    ref = register(system, source)
    manager.core.wait(manager.insert_timeseries(
        source_id=source, stream_name="temperature", rows=[(1000, 20), (2000, 22)],
        request_id=source,
    ).receipt)
    module = tmp_path / "identity.py"
    module.write_text(
        "def identify(frame, context):\n"
        "    return {'identity': context['group']}\n"
        "def identify_after(frame, context, previous):\n"
        "    return {'identity': context['group']}\n"
    )
    selection = Selection(
        f"SELECT ?stream ?tank WHERE {{ BIND(<{ref}> AS ?stream) BIND(<urn:tank> AS ?tank) }}",
        group=grouping,
    )
    function = captured(module, "identify_after" if sequential else "identify")
    assert function.sequential is sequential
    declaration = App(source, {"input": selection}, {"identity": Output(value_kind="text")}, function)
    state, = deploy(client, declaration)
    assert state["error"] is None, state
    expected = {"tank": "urn:tank", "stream": ref, None: source}[grouping]
    output = output_reference(source, expected, "identity")
    snapshot = manager.core.engine.snapshot()
    assert value(snapshot, output, 1000) == expected
    assert value(snapshot, output, 2000) == expected
    manager.remove_apps([source])


def test_a_chain_repairs_corrections_and_deletions(system, tmp_path):
    manager, _, client = system
    source = "repairs"
    ref = register(system, source)
    manager.core.wait(manager.insert_timeseries(
        source_id=source, stream_name="temperature", rows=[(1000, 10), (2000, 20)],
        request_id="initial",
    ).receipt)
    module = tmp_path / "calculations.py"
    module.write_text(
        "def total(frame, context):\n"
        "    return {'total': frame['value'].sum() if frame.height else None}\n"
        "def double(frame, context):\n"
        "    return {'double': frame['value'][0] * 2 if frame.height else None}\n"
    )
    first = App(source, mean(source, ref).inputs, {"total": Output()}, captured(module, "total"))
    second = App(f"{source}-double", {"total": outputs_of(first, "total")}, {"double": Output()},
                 captured(module, "double"))
    try:
        assert [state["status"] for state in deploy(client, first, second)] == ["active", "active"]
        out = output_reference(second.name, "urn:tank", "double")
        snapshot = manager.core.engine.snapshot()
        assert [value(snapshot, out, t) for t in (1000, 2000)] == [20, 40]
        # A correction at one time repairs only that time downstream.
        receipt = manager.insert_timeseries(source_id=source, stream_name="temperature",
            rows=[(1000, 5)], request_id="corrected").receipt
        snapshot = manager.core.wait(receipt)
        assert [value(snapshot, out, t) for t in (1000, 2000)] == [10, 40]
        # Clearing the source retracts the whole chain.
        snapshot = manager.core.wait(manager.core.clear(source, "deleted", [ref]))
        assert value(snapshot, out, 1000) is None
        assert value(snapshot, out, 2000) is None
        assert client.inspect_app(first.name)["app"]["status"] == "active"
        assert client.inspect_app(second.name)["app"]["status"] == "active"
    finally:
        manager.remove_apps([name for name in (second.name, first.name) if name in manager.apps.state["apps"]])


def test_a_flow_totalizer_repairs_every_later_volume(system):
    from examples.soft_sensors import transforms

    manager, http, client = system
    ref = register(system, "flow-totalizer")
    template = mean("flow-totalizer", ref)
    hour = 3_600_000_000_000
    function = captured(transforms.__file__, "daily_volume")
    assert function.sequential
    deploy(client, App(template.name, template.inputs, {"volume": Output(), "rate": Output()}, function))

    def insert(rows, request_id):
        manager.core.wait(manager.insert_timeseries(
            source_id="flow-totalizer", stream_name="temperature", rows=rows, request_id=request_id,
        ).receipt)

    def volumes(*hours):
        snapshot = manager.core.engine.snapshot()
        return [value(snapshot, reference, int(h * hour)) for h in hours]

    reference = output_reference(template.name, "urn:tank", "volume")
    # A flow of 10 per hour, read hourly from 22:00 into the next day.
    insert([(h * hour, 10.0) for h in range(22, 27)], "flow")
    assert volumes(22, 23, 24, 25, 26) == [0, 10, 10, 20, 30]
    # A late reading of 30 at 22:30 adds 10 to every volume of that day.
    insert([(int(22.5 * hour), 30.0)], "late")
    assert volumes(22, 22.5, 23, 24, 25) == [0, 10, 20, 10, 20]
    manager.remove_apps([template.name])


def test_preview_reports_the_work_of_a_deploy_without_making_it(system):
    manager, http, client = system
    ref = register(system, "dry-run")
    manager.core.wait(
        manager.insert_timeseries(
            source_id="dry-run",
            stream_name="temperature",
            rows=[(8000, 12), (9000, 14)],
            request_id="dry-run",
        ).receipt
    )
    declaration = mean("dry-run-mean", ref)

    def preview(app):
        """Preview one declaration through the HTTP API."""
        (result,) = client.client.deploy_apps([app.to_dict()], dry_run=True)["apps"]
        return result

    report = preview(declaration)
    assert report["dry_run"] and report["within_limits"]
    added, = report["instances"]
    assert (added["windows"], added["input_rows"], added["output_rows"]) == (2, 2, 0)
    assert report["matches"] == {"input": 1} and report["warnings"] == []
    assert report["groups"] == {"urn:tank": {"input": [ref]}}
    # Nothing was deployed, published or activated.
    assert "dry-run-mean" not in {item["name"] for item in client.list_apps()["apps"]}
    assert not list(manager.graph_store.data_graph("derived:dry-run-mean"))

    # Against the deployed app, a new function recalculates every window;
    # the same declaration recalculates none.
    deploy(client, declaration)
    redefined = App(declaration.name, declaration.inputs, {"total": Output()},
                    captured(app_calculations.__file__, "total"))
    changed, = preview(redefined)["instances"]
    assert (changed["windows"], changed["input_rows"], changed["output_rows"]) == (2, 2, 2)
    same, = preview(declaration)["instances"]
    assert same["windows"] == same["output_rows"] == 0

    missing = App("dry-run-missing", {}, {"mean": Output()}, declaration.function)
    dependent = App("dry-run-dependent", {"mean": outputs_of(missing, "mean")}, {"mean": Output()},
                    declaration.function)
    response = http.post("/apps", json={"apps": [dependent.to_dict()], "dry_run": True})
    assert response.status_code == 400 and "not deployed" in response.text
    manager.remove_apps([declaration.name])


def test_engine_snapshot_waits_for_the_plan_to_catch_up_with_the_graph(system):
    manager, http, _ = system
    ref = register(system, "catch-up")
    query = f"SELECT ?stream ?group WHERE {{ VALUES ?stream {{ <{ref}> }} ?stream <urn:catch-up> ?group }}"
    declaration = App(
        "catch-up-mean", {"input": Selection(query)}, {"mean": Output()},
        captured(app_calculations.__file__, "mean"),
    )
    manager.insert_graph(f"<{ref}> <urn:catch-up> <urn:room:A> .", source_id="catch-up-groups")
    manager.deploy_apps([declaration])
    manager.core.wait(manager.insert_timeseries(
        source_id="catch-up", stream_name="temperature", rows=[(4000, 7)], request_id="one",
    ).receipt)
    moved = output_reference(declaration.name, "urn:room:B", "mean")
    # The graph moves the stream, as any graph write does before the apps
    # that read it install a plan; nothing has refreshed them yet.
    manager.graph_store.insert_graph(
        f"<{ref}> <urn:catch-up> <urn:room:B> .", replace=True,
        graph_uri=manager.graph_store.source_graph_uri("catch-up-groups"),
    )
    assert value(manager.core.engine.snapshot(), moved, 4000) is None
    response = http.get("/engine/snapshot")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["plan_current"] is True
    outputs = {
        stream for op in body["plan"]["instances"] if op["template"] == "catch-up-mean"
        for stream in op["outputs"].values()
    }
    assert outputs == {moved}
    assert value(manager.core.engine.snapshot(), moved, 4000) == 7
    manager.remove_apps([declaration.name])


def test_startup_refuses_an_engine_plan_without_acquirium_annotations(tmp_path):
    from acquirium.apps import Apps
    from acquirium.core import Core
    module = tmp_path / "calculation.py"
    module.write_text("def calculate(frame, context): return {}\n")
    core = Core(tmp_path / "engine.duckdb", module_paths=[str(tmp_path)])
    try:
        core.wait(core.activate("deploy", plan(module)))
        apps = Apps(core, graph=None, directory=tmp_path)
        with pytest.raises(ValueError, match="no Acquirium declaration"):
            apps.recover()
        assert len(core.plan_at()["templates"]) == 1
    finally:
        core.close()


def test_conversions_resolve_each_unit_once():
    from types import SimpleNamespace
    from acquirium.apps import Apps

    resolved = []

    class Converter:
        def resolve_unit(self, unit):
            resolved.append(unit)
            return SimpleNamespace(multiplier=2.0 if unit == "degF" else 1.0, offset=0.0, kind=unit[:3])

        @staticmethod
        def check_compatible(source, target):
            return source.kind == target.kind

    apps = Apps.__new__(Apps)
    apps.converter = Converter
    convert = apps._conversions("degC")
    assert resolved == []  # nothing resolves until an input needs it
    for _ in range(3):
        assert convert("degF") == dict(from_multiplier="2.0", from_offset="0.0",
                                       to_multiplier="1.0", to_offset="0.0")
    assert sorted(resolved) == ["degC", "degF"]
    with pytest.raises(ValueError, match="incompatible"):
        convert("psi")

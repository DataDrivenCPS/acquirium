from contextlib import closing
from datetime import datetime, timezone

import pytest

from acquirium.Server.manager import Manager
from acquirium.Storage import graph_store


@pytest.mark.parametrize("name", ["timeseries.duckdb", "timeseries.duckdb.wal", "escapement-epoch.duckdb", "escapement-epoch.duckdb.wal"])
@pytest.mark.parametrize("recreate", [False, True])
def test_manager_refuses_legacy_duckdb_before_creating_new_store(tmp_path, name, recreate):
    legacy = tmp_path / name
    legacy.write_bytes(b"legacy data")
    with pytest.raises(ValueError, match="Legacy Acquirium storage"):
        Manager(data_dir=tmp_path, exact_only=True, recreate=recreate)
    assert list(tmp_path.iterdir()) == [legacy]
    assert legacy.read_bytes() == b"legacy data"


def test_manager_refuses_legacy_location_from_active_config(tmp_path, monkeypatch):
    config = tmp_path / "acquirium.toml"
    config.write_text('[server]\ntimeseries_backend = "timescale"\n')
    monkeypatch.setenv("ACQUIRIUM_CONFIG", str(config))
    with pytest.raises(ValueError, match="Legacy DuckDB or TimescaleDB storage settings"):
        Manager.from_env()


def test_external_experiment_ledger_persists_until_manager_recreates_it(tmp_path, monkeypatch):
    # The external ledger and graph are real. This reset requires no ontology.
    monkeypatch.setattr(graph_store, "BUNDLED_FILES", ())
    monkeypatch.setattr(Manager, "_build_embedding_indexes", lambda self: None)
    options = {
        "data_dir": tmp_path / "server-data",
        "experiments_path": tmp_path / "external-storage" / "experiments.duckdb",
        "exact_only": True,
    }
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with closing(Manager(**options)) as manager:
        ledger = manager.experiments
        study = ledger.define("retained study")
        variable = ledger.declare(study["template_id"], "file", "input", "file", {})
        run = ledger.start(study["template_id"], {})
        artifact = ledger.attach_file(run["run_id"], variable["variable_id"], "input.txt", "text/plain", b"input")
        ledger.annotate_stream(run["run_id"], "urn:plant:flow", now)

    # A normal reopen keeps records even though their ledger is outside data_dir.
    with closing(Manager(**options)) as reopened:
        ledger = reopened.experiments
        assert ledger.study("retained study")["template_id"] == study["template_id"]
        assert len(ledger.observations(study["template_id"])) == 1
        assert len(ledger.stream_annotations()) == 1
        assert ledger.artifact(artifact["digest"])["data"] == b"input"

    # An explicit recreate clears that external ledger and leaves it ready for new runs.
    with closing(Manager(**options, recreate=True)) as cleared:
        ledger = cleared.experiments
        assert ledger.studies() == []
        assert ledger.stream_annotations() == []
        with cleared.ledger._own_conn() as conn:
            for table in ("experiment_templates", "experiment_variables", "experiment_runs",
                          "experiment_observations", "experiment_artifacts", "experiment_artifact_chunks"):
                assert conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
        with pytest.raises(KeyError):
            ledger.artifact(artifact["digest"])
        fresh = ledger.define("fresh study")
        result = ledger.declare(fresh["template_id"], "cost", "output", "scalar", {})
        new_run = ledger.start(fresh["template_id"], {})
        assert ledger.observe(new_run["run_id"], result["variable_id"], value=12.5)["sequence"] == 1


def test_managed_runtime_refuses_legacy_store_before_making_runtime_dir(tmp_path, separate_server):
    import acquirium as aq

    legacy = tmp_path / "escapement-epoch.duckdb"
    legacy.write_bytes(b"keep")
    with pytest.raises(ValueError, match="Legacy Acquirium storage.*choose a fresh data directory"):
        aq.init(data_dir=tmp_path)
    assert list(tmp_path.iterdir()) == [legacy]
    assert legacy.read_bytes() == b"keep"


@pytest.mark.parametrize("setting, value", [
    ("partition_interval", 0), ("seal_after", -1), ("retention", float("inf")),
    ("retention", float("nan")), ("seal_after", True), ("stream_groups", 0),
    ("settlement_rows", 0), ("change_log_rows", -1),
])
def test_invalid_storage_policy_precedes_recreate(tmp_path, setting, value):
    original = tmp_path / "keep"
    original.touch()
    with pytest.raises(ValueError, match=setting):
        Manager(tmp_path, recreate=True, **{setting: value})
    assert list(tmp_path.iterdir()) == [original]


@pytest.mark.parametrize("age, files", [('"none"', 0), ("0", 1)])
def test_tier_settings_reach_directory_store(tmp_path, monkeypatch, age, files):
    from acquirium.Server.config import load_config
    from tests.unit.test_escapement_core import frame

    config = tmp_path / "settings.toml"
    config.write_text(
        '[server]\ndata_dir="data"\nexact_only=true\nduckdb_memory_limit="512MiB"\n'
        f'partition_interval=3600\nstream_groups=2\nseal_after={age}\nretention="none"\n'
        'change_log_rows=7\nsettlement_rows=3\n'
    )
    monkeypatch.setattr(graph_store, "BUNDLED_FILES", ())
    monkeypatch.setattr(Manager, "_build_embedding_indexes", lambda self: None)
    monkeypatch.setenv("ACQUIRIUM_CONFIG", str(config))
    env = {}
    load_config(config).apply_server_env(env)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    root = tmp_path / "data" / "escapement"
    with closing(Manager.from_env()) as manager:
        core = manager.core
        core.wait(core.ingest("gateway", "id", frame([0], [42])).receipt)
        core.engine.flush()
        assert (root / "catalog.duckdb").is_file()
        assert core.engine.status()["layout"] == 11
        assert core.engine.status()["sealed_files"] == files
        assert len(list(root.rglob("*.parquet"))) == files
        assert core.engine.status()["retention"] == 0


def test_recreate_preserves_an_older_directory_store(tmp_path):
    import duckdb

    root = tmp_path / "escapement"
    root.mkdir()
    catalog = root / "catalog.duckdb"
    with duckdb.connect(str(catalog)) as db:
        db.execute("CREATE TABLE store_state AS SELECT 10 AS layout")
    original = catalog.read_bytes()
    with pytest.raises(ValueError, match="Legacy Acquirium storage"):
        Manager(tmp_path, recreate=True)
    assert catalog.read_bytes() == original

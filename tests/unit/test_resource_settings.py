"""Resource settings: worker pools and DuckDB's memory limit.

Each case starts a manager the way ``acquirium server`` does, from a TOML
file applied to the environment, and checks what reaches ``Engine.open``.
The worker-pool case also counts the worker processes Escapement starts.
"""

import os
from contextlib import closing

import psutil
import pytest

import acquirium.core as core_module
from acquirium.Server import memory
from acquirium.Server.config import load_config
from acquirium.Server.manager import Manager
from acquirium.Server.memory import total_memory
from acquirium.Storage import graph_store
from acquirium.internals.models import MAX_TABLE_ROWS, compute_stream_uri
from tests import transform_calculations
from tests.transform_helpers import captured, declare, deploy, stream_input
from acquirium.transforms import Output

SERVER = '[server]\ndata_dir="data"\nexact_only=true\n'
VARIABLES = ("ACQUIRIUM_RETENTION", "ACQUIRIUM_HISTORY_EPOCHS", "ACQUIRIUM_LIVE_WORKERS", "ACQUIRIUM_BUILD_WORKERS", "ACQUIRIUM_EVALUATION_ROW_BUDGET",
             "ACQUIRIUM_DUCKDB_MEMORY_LIMIT", "ESCAPEMENT_DUCKDB_MEMORY_LIMIT", "ACQUIRIUM_ENGINE_WORKERS", "ACQUIRIUM_MEMORY_LIMIT", "ACQUIRIUM_ENGINE_SCHEMA")


@pytest.fixture
def start(tmp_path, monkeypatch):
    """Start a manager from ``server`` TOML lines and ``environ`` overrides.

    Returns the manager and the keyword arguments ``Engine.open`` received;
    the real engine opens with them.
    """
    monkeypatch.setattr(graph_store, "BUNDLED_FILES", ())
    monkeypatch.setattr(Manager, "_build_embedding_indexes", lambda self: None)
    for name in VARIABLES:
        monkeypatch.delenv(name, raising=False)
    seen = {}
    real = core_module.Engine.open

    def spy(path, **settings):
        seen.update(settings)
        return real(path, **settings)

    monkeypatch.setattr(core_module.Engine, "open", spy)

    def started(server="", environ=None):
        config = tmp_path / "acquirium.toml"
        config.write_text(SERVER + server)
        monkeypatch.setenv("ACQUIRIUM_CONFIG", str(config))
        for key, value in (environ or {}).items():
            monkeypatch.setenv(key, value)
        # The real precedence: the file fills only what the environment
        # does not already set.
        env = dict(os.environ)
        load_config(config).apply_server_env(env)
        for key, value in env.items():
            if os.environ.get(key) != value:
                monkeypatch.setenv(key, value)
        return Manager.from_env(), seen

    return started


def test_default_resources_and_engine_managed_history(start):
    manager, settings = start()
    with closing(manager):
        assert settings["workers"] == 2
        assert "retention" not in settings and "history_epochs" not in settings
        assert settings["memory_limit"] == total_memory() // 4 and "schema" not in settings
        assert manager.resources["duckdb_memory_limit"] == {"value": total_memory() // 4, "default": True}
        # Omitted overrides are left out, so Escapement's defaults apply:
        # build workers inherit the live count, and the budget is 500,000.
        assert "build_workers" not in settings
        assert {"pass_rows", "partition_interval", "stream_groups",
                "seal_after", "change_log_rows", "settlement_rows"}.isdisjoint(settings)
        # Arrow inserts may carry more rows than Escapement's default limits
        # allow, and fewer requests may then share an epoch.
        assert settings["max_request_rows"] == MAX_TABLE_ROWS
        assert settings["epoch_requests"] * settings["max_request_rows"] < 2_500_000


def test_escapements_own_memory_variable_still_applies(start):
    manager, settings = start("", {"ESCAPEMENT_DUCKDB_MEMORY_LIMIT": "512MiB"})
    with closing(manager):
        assert "memory_limit" not in settings
        assert manager.resources["duckdb_memory_limit"] == {"value": None, "default": True}


def test_the_default_memory_limit_respects_a_container(tmp_path, monkeypatch):
    host = psutil.virtual_memory().total
    v2, v1 = tmp_path / "memory.max", tmp_path / "memory.limit_in_bytes"
    monkeypatch.setattr(memory, "_CONTAINER_LIMITS", (v2, v1))
    monkeypatch.delenv("ESCAPEMENT_DUCKDB_MEMORY_LIMIT", raising=False)
    assert memory.total_memory() == host
    # Neither version's way to say "no limit" is a limit.
    v2.write_text("max\n")
    v1.write_text("9223372036854771712\n")
    assert memory.total_memory() == host
    v1.write_text(f"{2 << 30}\n")
    assert memory.default_duckdb_memory_limit() == 512 << 20
    v2.write_text(f"{1 << 30}\n")
    assert memory.default_duckdb_memory_limit() == 256 << 20


@pytest.mark.parametrize("key", [
    "evaluation_row_budget", "epoch_requests", "partition_interval", "stream_groups",
    "seal_after", "change_log_rows", "settlement_rows",
])
def test_automatic_settings_fail_explicitly(start, key):
    with pytest.raises(ValueError, match=key):
        start(f"{key} = 1")
    variable = f"ACQUIRIUM_{key.upper()}"
    with pytest.raises(ValueError, match=variable):
        start("", {variable: "1"})


@pytest.mark.parametrize("key", ["retention", "history_epochs"])
def test_version_policy_is_internal(start, key):
    with pytest.raises(ValueError, match=key):
        start(f"{key} = 1")
    variable = f"ACQUIRIUM_{key.upper()}"
    with pytest.raises(ValueError, match=variable):
        start("", {variable: "1"})


def test_explicit_settings_are_forwarded(start):
    manager, settings = start(
        'live_workers = 3\nbuild_workers = 1\n'
        'duckdb_memory_limit = "512MiB"\n'
    )
    with closing(manager):
        assert (settings["workers"], settings["build_workers"]) == (3, 1)
        assert "pass_rows" not in settings
        assert settings["memory_limit"] == "512MiB"


def test_the_environment_overrides_the_file(start):
    manager, settings = start(
        "live_workers = 3\nbuild_workers = 3\n",
        {"ACQUIRIUM_BUILD_WORKERS": "1"},
    )
    with closing(manager):
        assert (settings["workers"], settings["build_workers"]) == (3, 1)


@pytest.mark.parametrize("server, environ, message", [
    ("live_workers = 0\n", {}, "live_workers must be a positive integer"),
    ("build_workers = -1\n", {}, "build_workers must be a positive integer"),
    ("evaluation_row_budget = 2.5\n", {}, "Remove evaluation_row_budget"),
    ("live_workers = true\n", {}, "live_workers must be a positive integer"),
    ("", {"ACQUIRIUM_BUILD_WORKERS": "two"}, "build_workers must be a positive integer"),
    ('engine_schema = "old"\n', {}, "Remove engine_schema"),
    ("", {"ACQUIRIUM_ENGINE_SCHEMA": "old"}, "ACQUIRIUM_ENGINE_SCHEMA"),
    ("engine_workers = 2\n", {}, "engine_workers was renamed: use live_workers"),
    ('memory_limit = "1GB"\n', {}, "memory_limit was renamed: use duckdb_memory_limit"),
    ("", {"ACQUIRIUM_ENGINE_WORKERS": "2"}, "use ACQUIRIUM_LIVE_WORKERS"),
    ("", {"ACQUIRIUM_MEMORY_LIMIT": "1GB"}, "use ACQUIRIUM_DUCKDB_MEMORY_LIMIT"),
])
def test_invalid_and_renamed_settings_are_refused(start, server, environ, message):
    with pytest.raises(ValueError, match=message):
        start(server, environ)


def test_duckdb_sizes_are_parsed_by_escapement(start):
    # Escapement keeps parsing the size, and refuses one it cannot read.
    with pytest.raises(Exception, match="memory_limit must be a positive byte integer or size string"):
        start('duckdb_memory_limit = "lots"\n')


def _build_workers_started(start, server):
    """Install a mean over existing readings, wait for its build and count
    Escapement's worker processes. No write follows, so only the build pool
    runs calculations."""
    manager, _ = start(server)
    with closing(manager):
        source = "pool-source"
        ref = str(compute_stream_uri(source, "reading"))
        manager.register_streams([dict(source_id=source, stream_name="reading", value_kind="numeric")])
        rows = [(t * 60_000_000_000, float(t)) for t in range(600)]
        receipt = manager.insert_timeseries_batch(source, {"reading": rows}).receipt
        manager.core.wait(receipt)
        deploy(manager, declare("pooled", {"input": stream_input(ref)}, {"mean": Output()},
                                captured(transform_calculations.__file__, "Mean")))
        manager.core.wait(receipt, built=True, timeout=120)
        workers = [p for p in psutil.Process().children(recursive=True)
                   if "escapement_worker" in " ".join(p.cmdline())]
        return len(workers)


@pytest.mark.parametrize("server, expected", [
    ("live_workers = 3\n", 3),
    ("live_workers = 3\nbuild_workers = 1\n", 1),
])
def test_the_build_pool_inherits_or_overrides_the_live_count(start, server, expected):
    assert _build_workers_started(start, server) == expected

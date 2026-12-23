"""Configured actors run as child processes that reload reconciles.

A real local server starts each [[actors]] entry in its own process. Reloads
start, keep, restart and remove them, and a removed actor's checkpoint and
state directory are deleted, even when it was removed while the server was
down. ``acquirium actor list`` and ``acquirium actor logs`` show a crashed
actor and what it printed, and a reload restarts it.
"""

from __future__ import annotations

import json
import os
import signal
import time
from urllib.parse import urlsplit

import pytest
import requests
from typer.testing import CliRunner

import acquirium as aq
from acquirium.cli import app as cli
from acquirium.internals.models import compute_stream_uri

pytestmark = pytest.mark.usefixtures("separate_server")

ACTORS = '''
import acquirium as aq


class Counter(aq.Actor):
    outputs = {"count": aq.Output()}
    timers = {"tick": "100ms"}

    def initial_state(self):
        return 0

    def on_timer(self, tick):
        print(f"{self.name} counted {self.state + 1}", flush=True)
        return aq.Transition(self.state + 1, {"count": [(tick.scheduled_at, self.state + 1)]})


counters = [Counter(name="a"), Counter(name="b")]
single = Counter(name="a")
'''


def _configure(path, *specs):
    """Write a config that lists ``specs`` as [[actors]] entries."""
    path.write_text(
        '[server]\ndata_dir = "data"\nport = 0\nexact_only = true\n'
        + "".join(f'\n[[actors]]\nspec = "{spec}"\n' for spec in specs)
    )


def _poll(check, *, timeout: float = 30, message: str):
    """Return the first result a readiness check produces before its deadline."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result is not None:
            return result
        time.sleep(0.1)
    raise AssertionError(f"timed out after {timeout}s: {message}")


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_reload_starts_restarts_and_removes_actor_processes(tmp_path):
    (tmp_path / "counters.py").write_text(ACTORS)
    config = tmp_path / "acquirium.toml"
    state = tmp_path / "data" / "actor-state"
    _configure(config, "counters.py:counters")
    client = aq.init(config=config, timeout=120)
    base = client.client.base_url

    address = urlsplit(base)

    def processes():
        return {info["name"]: info for info in requests.get(f"{base}/actors", timeout=10).json()["actors"]}

    def command(*args):
        """Run an acquirium CLI command against this server and return its output."""
        result = CliRunner().invoke(cli, [*args, "--server-url", address.hostname,
                                          "--server-port", str(address.port)])
        assert result.exit_code == 0, result.output
        return result.output

    def counts(name, minimum):
        """The actor's published counts once it has at least ``minimum``."""
        frame = client.client.timeseries_df(str(compute_stream_uri(f"actor:{name}", "count")))
        return frame["value"].to_list() if frame.height >= minimum else None

    try:
        # Each configured actor publishes from its own process.
        _poll(lambda: counts("b", 2), message="b publishes")
        started = processes()
        assert set(started) == {"a", "b"}
        assert {info["status"] for info in started.values()} == {"running"}
        assert os.getpid() not in {info["pid"] for info in started.values()}

        # A dry run reports the removal and changes nothing.
        _configure(config, "counters.py:single")
        preview = client.reload(dry_run=True)
        assert preview["actors"]["removed"] == ["b"]
        assert preview["conflicts"][0]["name"] == "a"
        assert processes().keys() == started.keys()

        # Removing b stops its process and deletes its checkpoint; the unchanged a keeps running.
        result = client.reload(allow_replacement=True)["actors"]
        assert (result["removed"], result["kept"], result["failed"]) == (["b"], ["a"], {})
        assert processes().keys() == {"a"}
        assert processes()["a"]["pid"] == started["a"]["pid"]
        assert not _pid_alive(started["b"]["pid"])
        assert client.client.actor_checkpoint("b") is None
        assert not (state / "b").exists()

        # Editing the file restarts a in a new process, from its committed count.
        committed = len(_poll(lambda: counts("a", 2), message="a publishes"))
        (tmp_path / "counters.py").write_text(ACTORS + "\n# edited\n")
        assert client.reload()["actors"]["changed"] == ["a"]
        edited = processes()["a"]["pid"]
        assert edited != started["a"]["pid"]
        later = _poll(lambda: counts("a", committed + 2), message="a resumes")
        assert later == list(range(1, len(later) + 1))

        # A crashed actor is listed as failed, its log keeps what it printed,
        # and a reload restarts it.
        os.kill(edited, signal.SIGKILL)
        _poll(lambda: True if processes()["a"]["status"].startswith("failed") else None,
              message="a is listed as failed")
        assert "failed: exit code -9" in command("actor", "list")
        log = command("actor", "logs", "a", "-n", "1000")
        assert f"--- started pid {edited}" in log and "a counted" in log
        assert client.reload()["actors"]["restarted"] == ["a"]
        restarted = processes()["a"]["pid"]
        assert restarted != edited and "running" in command("actor", "list")
    finally:
        aq.shutdown()
    _poll(lambda: True if not _pid_alive(restarted) else None,
          timeout=15, message="actor process exits with its server")

    # An actor left out of the configuration while the server was down is removed at startup.
    _configure(config)
    client = aq.init(config=config, timeout=120)
    try:
        assert client.client.actor_checkpoint("a") is None
        assert not (state / "a").exists()
        assert requests.get(f"{client.client.base_url}/actors", timeout=10).json()["actors"] == []
    finally:
        aq.shutdown()


def test_startup_reports_failed_setup_and_reload_retries_only_that_child(tmp_path):
    """A broken actor leaves its healthy peer running through CLI and Python retries."""
    config = tmp_path / "acquirium.toml"
    (tmp_path / "counters.py").write_text(ACTORS)
    marker = tmp_path / "fail"
    marker.touch()
    (tmp_path / "retry.py").write_text(f'''
from pathlib import Path
import acquirium as aq

class Retry(aq.Actor):
    timers = {{"tick": "1s"}}

    def initial_state(self):
        if Path({str(marker)!r}).exists():
            raise RuntimeError("probe offline")
        return 0

    def on_timer(self, tick):
        return aq.Transition(self.state + 1)

retry = Retry(name="retry")
''')
    _configure(config, "counters.py:single", "retry.py:retry")
    acq = aq.init(config=config, timeout=120)
    try:
        status = acq.client.startup_status()
        assert status["installed"] and "retry" in status["error"]
        assert "probe offline" in status["deployment"]["actors"]["failed"]["retry"]
        started = {item["name"]: item for item in acq.client.list_actors()}
        assert started["a"]["status"] == "running"
        assert started["retry"]["status"].startswith("failed")
        address = urlsplit(acq.client.base_url)
        result = CliRunner().invoke(cli, ["reload", "--server-url", address.hostname,
                                          "--server-port", str(address.port)])
        assert result.exit_code == 1
        assert "probe offline" in result.output and "retry acquirium reload" in result.output
        document = CliRunner().invoke(cli, ["reload", "--json", "--server-url", address.hostname,
                                            "--server-port", str(address.port)])
        assert document.exit_code == 1
        partial = json.loads(document.stdout)
        assert not partial["ok"] and "probe offline" in partial["actors"]["failed"]["retry"]
        marker.unlink()
        report = acq.reload()["actors"]
        assert report["kept"] == ["a"] and report["restarted"] == ["retry"] and not report["failed"]
        after = {item["name"]: item for item in acq.client.list_actors()}
        assert after["a"]["pid"] == started["a"]["pid"]
        assert after["retry"]["status"] == "running"
        status = acq.client.startup_status()
        assert status["resolved"] and not status["result"]["actors"]["failed"]
    finally:
        aq.shutdown()

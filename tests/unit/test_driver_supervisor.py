"""Driver shutdown preserves exit failures and a shared deadline."""

import pickle
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import Mock, call

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from acquirium.Server.children import ChildStartsUnavailable, ChildSupervisor


def test_start_reaps_a_child_that_misses_the_setup_deadline(monkeypatch):
    spawn = subprocess.Popen
    children = []

    def stalled_child(_command, **options):
        proc = spawn(
            [sys.executable, "-c", "import pickle, sys, time; pickle.load(sys.stdin.buffer); time.sleep(10)"],
            **options,
        )
        children.append(proc)
        return proc

    monkeypatch.setattr("acquirium.Server.children.subprocess.Popen", stalled_child)
    supervisor = ChildSupervisor("localhost", 8000)
    with pytest.raises(TimeoutError, match="setup timed out"):
        supervisor.start_driver(spec="example:Sensor", config={"driver": {"setup_timeout": 0.2}})
    child, = children
    assert child.poll() is not None
    assert supervisor.list_drivers() == []


def test_child_exits_when_parent_stdin_closes_during_setup(tmp_path):
    started = tmp_path / "started"
    (tmp_path / "stalled.py").write_text(
        f"from pathlib import Path\nfrom time import sleep\nPath({str(started)!r}).touch()\nsleep(30)\n"
    )
    payload = {"spec": "stalled.py:Sensor", "config": {"__config_dir": str(tmp_path)}}
    with subprocess.Popen(
        [sys.executable, "-m", "acquirium.Drivers.runner"],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
    ) as child:
        try:
            pickle.dump(payload, child.stdin)
            child.stdin.flush()
            deadline = time.monotonic() + 10
            while not started.exists() and child.poll() is None and time.monotonic() < deadline:
                time.sleep(0.02)
            assert started.exists()
            child.stdin.close()
            assert child.wait(timeout=5) == 1
        finally:
            if child.poll() is None:
                child.kill()


@pytest.mark.parametrize("exit_code", [0, 3, None])
def test_stop_reports_exit_failure_or_timeout(exit_code):
    supervisor = ChildSupervisor("localhost", 8000)
    proc = Mock()
    proc.wait.side_effect = (
        [subprocess.TimeoutExpired("driver", 10), -9] if exit_code is None else [exit_code]
    )
    supervisor._children["sensor"] = {"kind": "driver", "name": "sensor", "proc": proc, "ready": True, "stopping": False}

    if exit_code == 3:
        with pytest.raises(RuntimeError, match="exit code 3"):
            supervisor.stop_driver("sensor")
    else:
        result = supervisor.stop_driver("sensor")
        assert result["stopped"] is (exit_code == 0)
        if exit_code is None:
            assert result["error"] == "shutdown timed out"
            proc.kill.assert_called_once()
    proc.stdin.close.assert_called_once()
    assert supervisor.list_drivers() == []


def test_stop_all_signals_every_driver_first_and_shares_one_deadline(monkeypatch, caplog):
    supervisor = ChildSupervisor("localhost", 8000)
    failed, stuck = Mock(), Mock()
    supervisor._children = {
        "failed": {"kind": "driver", "name": "failed", "proc": failed, "ready": True, "stopping": False},
        "stuck": {"kind": "driver", "name": "stuck", "proc": stuck, "ready": True, "stopping": False},
    }
    monkeypatch.setattr("acquirium.Server.children.time.monotonic", Mock(side_effect=[100, 104, 110]))

    def failed_exit(*, timeout):
        # Waiting on the first process must not delay signaling the others.
        stuck.stdin.close.assert_called_once()
        return 3

    failed.wait.side_effect = failed_exit
    stuck.wait.side_effect = [subprocess.TimeoutExpired("driver", 0), -9]
    supervisor.stop_all(timeout=10)

    failed.wait.assert_called_once_with(timeout=6)
    assert stuck.wait.call_args_list == [call(timeout=0), call()]
    stuck.kill.assert_called_once()
    assert "exit code 3" in caplog.text
    assert supervisor.list_drivers() == []
    supervisor.stop_all()
    with pytest.raises(ChildStartsUnavailable, match="shutting down"):
        supervisor.start_driver(spec="example:Sensor", config={})


def test_shutdown_reaps_a_child_still_in_setup_and_rejects_queued_starts(monkeypatch):
    spawn = subprocess.Popen
    spawned = Event()
    children = []

    def stalled_child(_command, **options):
        child = spawn([sys.executable, "-c", "import time; time.sleep(10)"], **options)
        children.append(child)
        spawned.set()
        return child

    monkeypatch.setattr("acquirium.Server.children.subprocess.Popen", stalled_child)
    supervisor = ChildSupervisor("localhost", 8000)
    with ThreadPoolExecutor(max_workers=2) as pool:
        pending = pool.submit(supervisor.start_driver, spec="example:Sensor", config={"driver": {"setup_timeout": 5}})
        assert spawned.wait(2)
        queued = pool.submit(supervisor.start_driver, spec="example:Second", config={"driver": {"setup_timeout": 5}})
        supervisor.stop_all(timeout=1)
        for start in (pending, queued):
            with pytest.raises(ChildStartsUnavailable, match="shutting down"):
                start.result(timeout=2)
    [child] = children
    assert child.poll() is not None


def test_shutdown_waits_for_a_driver_already_stopping():
    supervisor = ChildSupervisor("localhost", 8000)
    proc = Mock()
    supervisor._children["sensor"] = {"kind": "driver", "name": "sensor", "proc": proc, "ready": True, "stopping": False}
    stopping, drained = Event(), Event()

    def wait(*, timeout):
        if timeout == 3:
            stopping.set()
            assert drained.wait(timeout=3)
        else:
            drained.set()
        return 0

    proc.wait.side_effect = wait
    with ThreadPoolExecutor(max_workers=1) as pool:
        stopped = pool.submit(supervisor.stop_driver, "sensor", timeout=3)
        assert stopping.wait(2)
        supervisor.stop_all(timeout=1)
        assert drained.is_set()
        assert stopped.result(timeout=2) == {"name": "sensor", "stopped": True}


def test_reload_rejects_configured_drivers(tmp_path):
    from acquirium.cli import app

    config = tmp_path / "acquirium.toml"
    config.write_text('[[drivers]]\nspec = "example:Sensor"\n')
    result = CliRunner().invoke(app, ["server", "--config", str(config), "--reload"])
    assert result.exit_code == 1
    assert "Managed drivers and actors are unavailable with --reload" in result.output


@pytest.mark.parametrize("reason", ["The server is shutting down", "Managed drivers and actors are unavailable with --reload"])
def test_driver_start_endpoint_returns_503_when_starts_are_disabled(monkeypatch, reason):
    from acquirium.Server.app import app

    monkeypatch.setattr(app.state, "drivers", ChildSupervisor("localhost", 8000, start_disabled=reason), raising=False)
    response = TestClient(app).post("/drivers/start", json={"spec": "example:Sensor"})
    assert response.status_code == 503
    assert response.json() == {"detail": reason}


def test_child_logs_are_copied_to_a_file_that_rotates_and_can_be_followed(tmp_path, monkeypatch):
    from acquirium.Server import children

    monkeypatch.setattr(children, "LOG_MAX_BYTES", 200)
    supervisor = ChildSupervisor("localhost", 8000, log_directory=tmp_path)
    path = supervisor.log_path("actor", "actor:probe")
    assert path == tmp_path / "actors" / "probe.log"

    def run(lines):
        """Run a child that writes ``lines`` to stderr, copying its log as the supervisor does."""
        script = "import sys\n" + "".join(f"print({line!r}, file=sys.stderr)\n" for line in lines)
        proc = subprocess.Popen([sys.executable, "-c", script], stderr=subprocess.PIPE)
        children._copy_log(proc, path)
        proc.wait()

    run(["first"])
    assert supervisor.read_log("actor", "probe", lines=1)["text"] == "first\n"
    offset = supervisor.read_log("actor", "probe")["offset"]

    # A restart appends; reading from the offset returns only the new lines.
    run(["second"])
    follow = supervisor.read_log("actor", "probe", offset=offset)
    assert follow["text"].startswith("--- started pid") and follow["text"].endswith("second\n")

    # Past the size limit the log moves aside, and an old offset reads the new file from the top.
    run([f"line {i:03d} " + "x" * 40 for i in range(10)])
    assert path.with_name("probe.log.1").exists() and path.stat().st_size <= 200
    assert supervisor.read_log("actor", "probe", offset=follow["offset"])["text"] == path.read_text()
    with pytest.raises(KeyError, match="No log for driver 'missing'"):
        supervisor.read_log("driver", "missing")


def test_health_pipe_uses_the_original_process_record_after_restart():
    from concurrent.futures import Future
    from io import BytesIO
    from acquirium.Server.children import _await_setup

    supervisor = ChildSupervisor("localhost", 8000)
    proc = Mock(stdin=BytesIO(), stdout=BytesIO(
        b'{"ok":true}\n{"health":{"sources":["old"],"activity":{"failing":true}}}\n'
    ))
    proc.poll.return_value = None
    record = dict(name="probe", kind="driver", ready=True, stopping=False, spec="probe:Driver", proc=proc)
    supervisor._children["probe"] = record
    ready = Future()
    _await_setup(record, {}, "probe", ready)
    ready.result(timeout=1)
    assert supervisor.inspect_driver("probe")["status"] == "degraded"
    assert supervisor.drivers_for("old") == [{"name": "probe", "spec": "probe:Driver"}]

    replacement = dict(record, health={"sources": ["new"]})
    supervisor._children["probe"] = replacement
    proc.stdout = BytesIO(b'{"ok":true}\n{"health":{"sources":["late"]}}\n')
    _await_setup(record, {}, "probe", Future())
    assert supervisor.inspect_driver("probe")["sources"] == ["new"]
    assert not supervisor.drivers_for("late")
    proc.poll.return_value = 7
    assert not supervisor.drivers_for("new")
    assert supervisor.inspect_driver("probe")["status"] == "failed: exit code 7"


def test_noisy_hung_child_reports_health_and_is_killed_at_the_deadline(tmp_path, monkeypatch):
    """Fill more than a pipe buffer on stderr while the setup reader waits on stdout."""
    spawn = subprocess.Popen
    script = """
import sys
from time import sleep
from acquirium.internals.child_process import serve
class Hung:
    def __init__(self, payload):
        for i in range(2000):
            print('noisy setup', i, 'x' * 64)
        sys.stdout.flush()
    def set_health_reporter(self, report):
        report({'sources':['pump'], 'activity':{'failing':True}})
    def run(self):
        sleep(60)
    def stop(self):
        pass
sys.exit(serve(Hung))
"""
    def child(_command, **options):
        return spawn([sys.executable, "-c", script], **options)

    monkeypatch.setattr("acquirium.Server.children.subprocess.Popen", child)
    supervisor = ChildSupervisor("localhost", 8000, log_directory=tmp_path)
    try:
        info = supervisor.start_driver(spec="sample:Hung", config={"driver": {"setup_timeout": 10}})
        deadline = time.monotonic() + 5
        while (not supervisor.drivers_for("pump")
               or "noisy setup 1999" not in supervisor.read_log("driver", "Hung")["text"]):
            assert time.monotonic() < deadline
            time.sleep(0.02)
        assert supervisor.inspect_driver("Hung")["status"] == "degraded"
        assert "noisy setup 1999" in supervisor.read_log("driver", "Hung")["text"]
        stopped = supervisor.stop_driver(info["name"], timeout=0.1)
        assert stopped == {"name": "Hung", "stopped": False, "error": "shutdown timed out"}
        assert not supervisor.list_drivers()
    finally:
        supervisor.stop_all(timeout=0.2)


def test_diagnostics_samples_once_and_distinguishes_exit_from_setup_failure(tmp_path, monkeypatch):
    from acquirium.Server.actors import ActorSupervisor
    from acquirium.Server.app import app, diagnostics
    from importlib import import_module

    spawn = subprocess.Popen
    processes = []

    def child(_command, **options):
        script = """import pickle, sys
pickle.load(sys.stdin.buffer)
print('{"ok":true}', flush=True)
sys.exit(17)
"""
        processes.append(spawn([sys.executable, "-c", script], **options))
        return processes[-1]

    monkeypatch.setattr("acquirium.Server.children.subprocess.Popen", child)
    children = ChildSupervisor("localhost", 8000, log_directory=tmp_path)
    actors = ActorSupervisor(Mock(), children, directory=tmp_path)
    actors.failures["pump"] = "bad configuration"
    engine = Mock(return_value=dict(pending=2, evaluated=3, eligible=4))
    manager = Mock(resources={})
    manager.core.engine.status = engine
    manager.transforms.list.return_value = []
    memory = Mock(return_value=dict(pid=1, rss_bytes=24, peak_rss_bytes=28))
    monkeypatch.setattr(import_module("acquirium.Server.app"), "_server_memory", memory)
    for key, value in dict(manager=manager, actors=actors, drivers=children, started=time.monotonic(),
                           startup=dict(installed=True)).items():
        monkeypatch.setattr(app.state, key, value, raising=False)
    try:
        children.start_child("actor:meter", "meter", {}, setup_timeout=5, details={"kind": "actor"})
        assert processes[0].wait(timeout=5) == 17
        report = diagnostics()
        sample = report["observation"]
        assert {(row["name"], row["code"]) for row in sample["errors"]} == {
            ("meter", "exit"), ("pump", "setup")}
        assert "17" in sample["actors"]["failures"]["meter"]
        assert sample["engine"] == engine.return_value
        assert sample["memory"]["server"] == memory.return_value
        assert "engine" not in report and "memory" not in report
        engine.assert_called_once_with()
        memory.assert_called_once_with()
        manager.transforms.list.assert_called_once_with()
    finally:
        children.stop_all(timeout=1)

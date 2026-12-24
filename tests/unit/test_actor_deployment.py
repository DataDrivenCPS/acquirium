"""Configured actors: encoded state checkpoints and loading [[actors]].

Codec tests run an actor's runner on a thread against an in-process server;
tests/integration/test_actor_processes.py covers reconciling real processes.
"""

import json
import logging
import pickle
import sys
from time import monotonic, sleep
from unittest.mock import Mock
from uuid import uuid4

import pytest

from acquirium.internals.models import compute_stream_uri
from acquirium.Server import deployment
from acquirium.Server.actors import checkpoint_stream, commit_transition
from acquirium.Server.config import load_target
from tests.epoch_helpers import epoch_server, readings, run_actor

ACTORS = '''
import acquirium as aq


class Bag(aq.Actor):
    """Grows a frozenset, which JSON cannot hold, by one member per tick."""

    outputs = {"size": aq.Output()}
    timers = {"tick": "100ms"}
    state_codec = aq.PickleCodec

    def initial_state(self):
        return frozenset()

    def on_timer(self, tick):
        state = self.state | {len(self.state)}
        return aq.Transition(state, {"size": [(tick.scheduled_at, len(state))]})


class Counter(aq.Actor):
    outputs = {"count": aq.Output()}
    timers = {"tick": "100ms"}

    def initial_state(self):
        return 0

    def on_timer(self, tick):
        return aq.Transition(self.state + 1, {"count": [(tick.scheduled_at, self.state + 1)]})


counters = [Counter(name="a"), Counter(name="b")]
single = Counter(name="a")
'''


def actor_file(tmp_path, source=ACTORS):
    """Write the actor classes under a module name no other test uses."""
    path = tmp_path / f"actors_{uuid4().hex}.py"
    path.write_text(source)
    return path


def output(manager, actor, port):
    return readings(manager.core.engine.snapshot(), str(compute_stream_uri(f"actor:{actor}", port)))


def wait_for(manager, actor, port, minimum):
    deadline = monotonic() + 15
    while len(values := output(manager, actor, port)) < minimum:
        assert monotonic() < deadline, f"{actor} published {values}"
        sleep(0.02)
    return values


def checkpoint(manager, actor):
    values = readings(manager.core.engine.snapshot(), checkpoint_stream(actor))
    return json.loads(values[0]) if values else None


def test_codec_state_is_stored_beside_its_checkpoint_and_resumes(tmp_path):
    Bag = load_target(f"{actor_file(tmp_path)}:Bag")
    store = tmp_path / "actor-state" / "bag"
    with epoch_server(tmp_path) as (manager, _, client):
        with run_actor(Bag(name="bag"), client, tmp_path):
            wait_for(manager, "bag", "size", 3)
        # Stopping can interrupt the wait after a tick has been accepted.
        # Read its checkpoint and output only after that last tick publishes.
        manager.core.wait_for(manager.core.engine.status()["accepted"])
        # The checkpoint names the bytes; only the latest published bytes remain.
        saved = checkpoint(manager, "bag")
        last = output(manager, "bag", "size")[-1]
        assert saved["codec"] == "acquirium.ObjectCodecs:PickleCodec"
        assert saved["runtime"]["interpreter"][1:] == list(sys.version_info[:2])
        # Stopping can interrupt a tick after it stored its bytes but before it
        # published; those unreferenced bytes are deleted when the actor restarts.
        blob = store / f"{saved['sha256']}.state"
        assert blob.stat().st_size == saved["size"]
        assert pickle.loads(blob.read_bytes()) == frozenset(range(int(last)))

    with epoch_server(tmp_path) as (manager, _, client):
        with run_actor(Bag(name="bag"), client, tmp_path):
            # The restarted actor decodes the committed set and keeps growing it.
            sizes = wait_for(manager, "bag", "size", int(last) + 1)
            assert sizes[int(last)] == last + 1
        # Each commit deletes the earlier states. A tick interrupted by stop
        # may leave its own bytes too: its checkpoint can still publish, so
        # they are kept until the next start has waited for it.
        latest = checkpoint(manager, "bag")["sha256"]
        assert f"{latest}.state" in {path.name for path in store.glob("*.state")}
        assert len(list(store.glob("*.state"))) <= 2


def test_a_checkpoint_from_other_library_versions_fails_the_start(tmp_path, monkeypatch):
    Bag = load_target(f"{actor_file(tmp_path)}:Bag")
    with epoch_server(tmp_path) as (manager, _, client):
        with run_actor(Bag(name="bag"), client, tmp_path):
            wait_for(manager, "bag", "size", 1)
        # Match the restart barrier. A pending tick from the old worker can
        # otherwise look like an update by the rejected worker.
        manager.core.wait_for(manager.core.engine.status()["accepted"])
        committed = checkpoint(manager, "bag")

        # Decoding with other versions could build the wrong objects, so the actor refuses.
        monkeypatch.setattr("acquirium.actor_runner._state_runtime",
                            lambda actor: {"interpreter": ["cpython", 2, 7], "distributions": {}})
        with pytest.raises(ValueError, match="was written with another runtime"):
            with run_actor(Bag(name="bag"), client, tmp_path):
                pass
        assert checkpoint(manager, "bag") == committed


def test_a_state_over_the_size_limit_is_not_committed(tmp_path, caplog, monkeypatch):
    Bag = load_target(f"{actor_file(tmp_path)}:Bag")
    # An empty frozenset pickles under the limit; one member does not fit.
    monkeypatch.setattr("acquirium.actor_runner.MAX_STATE_BYTES", len(pickle.dumps(frozenset(), protocol=5)))
    with epoch_server(tmp_path) as (manager, _, client):
        with caplog.at_level(logging.ERROR, logger="acquirium.actor_runner"):
            with run_actor(Bag(name="bag"), client, tmp_path):
                deadline = monotonic() + 15
                while "limit for actor state" not in caplog.text:
                    assert monotonic() < deadline
                    sleep(0.02)
        assert output(manager, "bag", "size") == []


def test_the_server_rejects_outputs_that_do_not_match_their_value_kind(tmp_path):
    import requests

    source = "actor:probe"
    with epoch_server(tmp_path) as (manager, _, client):
        client.register_streams([dict(source_id=source, stream_name="level", value_kind="numeric"),
                                 dict(source_id=source, stream_name="note", value_kind="text")])

        def commit(request_id, port, number, text):
            rows = {"stream_name": [port], "ts": [1], "number": [number], "text": [text]}
            return client.client.actor_commit("probe", request_id, '{"state": 1, "timers": {}}', rows)

        # Each mismatch is a 400 and commits neither the reading nor the checkpoint.
        for request_id, port, number, text, expected in [
            ("text-for-number", "level", None, "high", "'level' requires a finite number"),
            ("number-for-text", "note", 1.0, None, "'note' requires text"),
            ("unknown-port", "missing", 1.0, None, "is not registered"),
        ]:
            with pytest.raises(requests.HTTPError, match=expected) as raised:
                commit(request_id, port, number, text)
            assert raised.value.response.status_code == 400
        # The client cannot send NaN as JSON, but another HTTP client can.
        with pytest.raises(ValueError, match="'level' requires a finite number"):
            commit_transition(manager, "probe", "nan", "{}",
                              {"stream_name": ["level"], "ts": [1], "number": [float("nan")], "text": [None]})
        assert checkpoint(manager, "probe") is None

        commit("valid", "level", 2.5, None)
        assert output(manager, "probe", "level") == [2.5]
        assert checkpoint(manager, "probe")["state"] == 1


def test_reload_installs_nothing_when_an_entry_fails(tmp_path):
    path = actor_file(tmp_path)
    config = {"__config_dir": str(tmp_path), "actors": [
        {"spec": f"{path.name}:single"},
        {"spec": f"{path.name}:missing"},
    ]}
    manager, actors = Mock(), Mock()
    manager.transforms.installed.return_value = ([], False)
    actors.known.return_value = set()
    actors.failures = {}
    actors.running.return_value = []
    actors.locations.return_value = {}
    manager.transforms.locations.return_value = {}
    with pytest.raises(deployment.DeploymentError, match=r"\[\[actors\]\] .*:missing"):
        deployment.reload(manager, actors, config)
    manager.apply_transforms.assert_not_called()
    actors.reconcile.assert_not_called()
    manager.register_streams.assert_not_called()


def test_reload_refuses_entry_keys_besides_spec(tmp_path):
    path = actor_file(tmp_path)
    config = {"__config_dir": str(tmp_path), "actors": [{"spec": f"{path.name}:single", "limit": 3}]}
    manager, actors = Mock(), Mock()
    manager.transforms.installed.return_value = ([], False)
    actors.known.return_value = set()
    actors.failures = {}
    actors.running.return_value = []
    actors.locations.return_value = {}
    manager.transforms.locations.return_value = {}
    with pytest.raises(deployment.DeploymentError, match=r"unknown key\(s\) limit"):
        deployment.reload(manager, actors, config)
    actors.reconcile.assert_not_called()


def test_reload_installs_listed_instances_and_registers_outputs(tmp_path):
    path = actor_file(tmp_path)
    config = {"__config_dir": str(tmp_path), "actors": [{"spec": f"{path.name}:counters"}]}
    manager, actors = Mock(), Mock()
    manager.transforms.installed.return_value = ([], False)
    actors.known.return_value = set()
    actors.failures = {}
    actors.running.return_value = []
    actors.locations.return_value = {}
    manager.transforms.locations.return_value = {}
    from threading import RLock
    manager.transforms.configuration = RLock()
    manager.register_actor_outputs.return_value = {"changed": True}
    manager.apply_transforms.return_value = {"added": [], "removed": [], "transforms": []}
    actors.reconcile.return_value = {"added": ["a", "b"]}
    result = deployment.reload(manager, actors, config)
    assert result["actors"] == {"added": ["a", "b"]}
    manager.register_actor_outputs.assert_called_once_with([
        {"source_id": f"actor:{name}", "stream_name": "count", "value_kind": "numeric"} for name in ("a", "b")
    ])
    manager.apply_transforms.assert_called_once_with([], background=True, dry_run=False, locations={}, staged=None)
    # The dry run first checks the actors; the real reconcile follows the transforms.
    assert [call.kwargs.get("dry_run", False) for call in actors.reconcile.call_args_list] == [True, False]


@pytest.mark.parametrize("name", [".", "..", "...", "x.", "NUL", "con.txt", "COM1", "a/b", "a\\b"])
def test_actor_name_must_be_a_portable_state_directory(tmp_path, name):
    counter = load_target(f"{actor_file(tmp_path)}:Counter")
    with pytest.raises(ValueError, match="directory name"):
        counter(name=name)


def test_recovery_validates_every_directory_before_clearing_any_checkpoint(tmp_path, monkeypatch):
    from acquirium.Server.actors import ActorSupervisor

    root = tmp_path / "actor-state"
    sibling = root / "a"
    sibling.mkdir(parents=True)
    sentinel = sibling / "saved.state"
    sentinel.write_bytes(b"preserve")
    unsafe = root / "z"
    unsafe.symlink_to(sibling, target_is_directory=True)
    core, children, remove = Mock(), Mock(), Mock()
    children.children.return_value = []
    supervisor = ActorSupervisor(core, children, directory=tmp_path)
    monkeypatch.setattr("acquirium.Server.actors.shutil.rmtree", remove)
    with pytest.raises(ValueError, match="Unsafe"):
        supervisor.reconcile([])
    core.clear.assert_not_called()
    remove.assert_not_called()
    assert sentinel.read_bytes() == b"preserve"

    unsafe.unlink()
    remove.side_effect = PermissionError("cannot remove")
    with pytest.raises(PermissionError, match="cannot remove"):
        supervisor.reconcile([])
    remove.assert_called_once_with(sibling)
    assert supervisor.status() == [{"name": "a", "status": "stopped"}]


def test_codec_refuses_missing_corrupt_or_redirected_bytes(tmp_path):
    from acquirium.actor_runner import _Checkpoints

    bag = load_target(f"{actor_file(tmp_path)}:Bag")(name="bag")
    folder = tmp_path / "actor-state" / "bag"
    store = _Checkpoints(bag, folder)
    saved = store.encode(frozenset({1}), {"tick": 5})
    blob = folder / (json.loads(saved)["sha256"] + ".state")
    original = blob.read_bytes()
    blob.write_bytes(b"x" * len(original))
    with pytest.raises(ValueError, match="no longer match"):
        store.restore(saved)
    blob.unlink()
    with pytest.raises(ValueError, match="missing"):
        store.restore(saved)
    sibling = tmp_path / "other"
    sibling.write_bytes(original)
    blob.symlink_to(sibling)
    with pytest.raises(ValueError, match="Unsafe"):
        store.restore(saved)
    assert sibling.read_bytes() == original


def test_snapshot_cannot_reinstall_old_plan_between_actor_registration_and_reload(tmp_path, monkeypatch):
    """An actor tick arriving during compilation must not invalidate the reload."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    monkeypatch.setattr("acquirium.Storage.graph_store.BUNDLED_FILES", ())

    path = actor_file(tmp_path)
    config = {"__config_dir": str(tmp_path), "actors": [{"spec": f"{path.name}:counters"}]}
    with epoch_server(tmp_path) as (manager, _, _), ThreadPoolExecutor(1) as pool:
        compiling, resume = Event(), Event()
        candidate = manager.transforms._candidate

        def paused(*args, **kwargs):
            plan = candidate(*args, **kwargs)
            if not compiling.is_set():
                compiling.set()
                assert resume.wait(10)
            return plan

        monkeypatch.setattr(manager.transforms, "_candidate", paused)
        actors = Mock()
        actors.locations.return_value = {}
        actors.reconcile.return_value = {}
        installing = pool.submit(deployment.reload, manager, actors, config)
        try:
            assert compiling.wait(10)
            _, current = manager.engine_snapshot(timeout=0)
        finally:
            resume.set()
        assert "receipt" not in installing.result(timeout=10)["transforms"]
        assert not current
        assert manager.engine_snapshot(timeout=0)[1]


def test_actor_codec_limit_is_validated_and_sent_to_the_child(tmp_path):
    """Reject bad limits before spawning and pass the exact file limit on setup."""
    from acquirium.Server.actors import ActorSupervisor
    from acquirium.Server.config import load_config, positive_setting

    children = Mock()
    children.children.return_value = []
    config = tmp_path / "acquirium.toml"
    config.write_text("[server]\nactor_state_max_bytes = 4096\n")
    env = {}
    load_config(config).apply_server_env(env)
    setting = positive_setting("actor_state_max_bytes", env["ACQUIRIUM_ACTOR_STATE_MAX_BYTES"])
    for invalid in (0, -1, True, 0.5):
        with pytest.raises(ValueError, match="actor_state_max_bytes"):
            ActorSupervisor(Mock(), children, directory=tmp_path, max_state_bytes=invalid)
    children.start_child.assert_not_called()
    bag = load_target(f"{actor_file(tmp_path)}:Bag")(name="bag")
    supervisor = ActorSupervisor(Mock(), children, directory=tmp_path, max_state_bytes=setting)
    assert not supervisor.reconcile([bag])["failed"]
    payload = children.start_child.call_args.args[2]
    assert payload["max_state_bytes"] == 4096


def test_preview_binds_proposed_actor_outputs_and_rejects_ambiguity(tmp_path, monkeypatch):
    """The query must see new registrations before either child starts."""
    from acquirium.StreamMetadata import HAS_EXTERNAL_REFERENCE
    from acquirium.transforms import Output, Selection
    from tests import transform_calculations
    from tests.transform_helpers import captured, declare

    monkeypatch.setattr("acquirium.Storage.graph_store.BUNDLED_FILES", ())
    path = actor_file(tmp_path)
    counters = load_target(f"{path}:counters")
    streams = [str(compute_stream_uri(item.source_id, "count")) for item in counters]
    query = Selection(f"SELECT DISTINCT ?stream WHERE {{ ?point <{HAS_EXTERNAL_REFERENCE}> ?stream . "
                      f"VALUES ?stream {{ <{streams[0]}> <{streams[1]}> }} }}")
    transform = declare("mean", {"input": query}, {"mean": Output()},
                        captured(transform_calculations.__file__, "Mean"))
    entries = {"transforms": [deployment.Configured("transform", transform, "t:mean", "t:mean")],
               "actors": [deployment.Configured("actor", item, "a:counters", "a:counters") for item in counters]}
    second = entries["actors"].pop()
    monkeypatch.setattr(deployment, "load", lambda cfg, reads, section, kinds, **kw: entries[section])
    actors = Mock()
    actors.locations.return_value = {}
    actors.known.return_value = set()
    actors.running.return_value = []
    actors.failures = {}
    actors.reconcile.return_value = {}
    with epoch_server(tmp_path) as (manager, _, _):
        before = manager.core.engine.snapshot().plan()
        preview, = deployment.reload(manager, actors, {}, dry_run=True)["transforms"]["transforms"]
        assert preview["instances"][0]["status"] == "ready"
        assert not manager.graph_store.data_graph("actor:a")
        assert manager.core.engine.snapshot().plan() == before
        assert manager.transforms.locations() == {}
        assert all(call.kwargs["dry_run"] for call in actors.reconcile.call_args_list)

        deployment.reload(manager, actors, {})
        assert manager.transforms.state["digest"] == preview["plan"]
        assert manager.transforms.locations() == {"mean": "t:mean"}
        entries["actors"].append(second)
        for dry in (True, False):
            with pytest.raises(deployment.DeploymentError, match="several measurements") as error:
                deployment.reload(manager, actors, {}, dry_run=dry)
            assert error.value.stage == ("rejected" if dry else "failed")
            assert bool(manager.graph_store.data_graph("actor:b")) == (not dry)


def test_preview_and_install_refuse_an_incompatible_actor_unit(tmp_path, monkeypatch):
    """An actor cannot undo a connected measurement's unit correction."""
    from acquirium.Server.actors import ActorSupervisor

    monkeypatch.setattr("acquirium.Storage.graph_store.BUNDLED_FILES", ())
    path = actor_file(tmp_path, ACTORS.replace('"count": aq.Output()',
                                               '"count": aq.Output(unit="http://qudt.org/vocab/unit/M")'))
    config = {"__config_dir": str(tmp_path), "actors": [{"spec": f"{path.name}:single"}]}
    with epoch_server(tmp_path) as (manager, _, _):
        manager.register_streams([dict(source_id="actor:a", stream_name="count", value_kind="numeric",
                                       property_uri="urn:point", unit="http://qudt.org/vocab/unit/DEG_C")])
        children = Mock()
        children.children.return_value = []
        actors = ActorSupervisor(manager.core, children, directory=tmp_path)
        before = manager.graph_store.graph_status()["source_version"]
        for dry in (True, False):
            with pytest.raises(deployment.DeploymentError, match="not convertible") as error:
                deployment.reload(manager, actors, config, dry_run=dry)
            assert error.value.stage == "rejected"
            assert manager.graph_store.graph_status()["source_version"] == before
            assert not actors.locations()
            children.start_child.assert_not_called()


def test_child_refuses_source_changed_after_parent_planned_start(tmp_path):
    """A new process must check the source against the parent's captured identity."""
    from acquirium.actor_runner import _start

    path = actor_file(tmp_path)
    actor = load_target(f"{path}:single")
    identity = actor.identity()
    path.write_text(ACTORS.replace("self.state + 1", "self.state + 2"))
    with pytest.raises(ValueError, match="changed since the actor was installed"):
        _start(dict(file=str(path), **{"class": "Counter"}, function=identity["function"],
                    server_url="127.0.0.1", server_port=1, use_ssl=False))


def test_actor_ports_follow_installed_configuration_across_restart(tmp_path):
    from acquirium.Server.deletion import OwnedStream

    path = actor_file(tmp_path)
    config = {"__config_dir": str(tmp_path), "actors": [{"spec": f"{path.name}:single"}]}
    actors = Mock()
    actors.locations.return_value = {}
    actors.known.return_value = set()
    actors.running.return_value = []
    actors.failures = {"a": "setup failed"}
    actors.reconcile.return_value = {"failed": actors.failures}
    target = dict(source_id="actor:a", stream_name="count")
    data = tmp_path / "data"
    with epoch_server(data) as (manager, _, _):
        deployment.reload(manager, actors, config)
        with pytest.raises(deployment.DeploymentError):
            deployment.reload(manager, actors, {"actors": [{"spec": "missing.py:a"}]})
        for operation in (manager.preview_stream_deletion, manager.delete_stream):
            with pytest.raises(OwnedStream, match="count.*actor 'a'.*reload"):
                operation(**target)

    with epoch_server(data) as (manager, _, _):
        with pytest.raises(OwnedStream):
            manager.delete_stream(**target)
        actors.failures.clear()
        deployment.reload(manager, actors, {})
        assert manager.delete_stream(**target)["status"] == "deleted"
        with pytest.raises(deployment.DeploymentError):
            deployment.reload(manager, actors, config)
        manager.undelete_stream(**target)
        deployment.reload(manager, actors, config)
        with pytest.raises(OwnedStream):
            manager.delete_stream(**target)


def test_lost_actor_reply_then_deletion_restores_the_published_checkpoint(tmp_path, monkeypatch):
    from requests import ConnectionError
    from acquirium.actor_runner import ActorRunner
    from acquirium.Storage.stream_lifecycle import StreamDeleted

    actor = load_target(f"{actor_file(tmp_path)}:single")
    source = actor.source_id
    rows = dict(stream_name=["count"], ts=[1], number=[42.0], text=[None])
    with epoch_server(tmp_path / "data") as (manager, _, client):
        client.register_streams([dict(source_id=source, stream_name=p, value_kind="numeric")
                                 for p in ("count", "other")])
        runner = ActorRunner(actor, client.client, tmp_path / actor.name)
        runner.setup()
        saved = runner.checkpoints.encode(42, {"tick": 1})
        submit = client.client.actor_commit
        calls = []

        def lose_first_reply(*args):
            calls.append(args)
            result = submit(*args)
            assert client.delete_stream(source_id=source, stream_name="count")["status"] == "deleted"
            raise ConnectionError("reply lost")

        monkeypatch.setattr(client.client, "actor_commit", lose_first_reply)
        assert not runner._commit("lost", saved, rows)
        assert len(calls) == 2 and runner.saved == saved and runner.committed_timers == {"tick": 1}
        with pytest.raises(StreamDeleted):
            commit_transition(manager, "a", "mixed", "bad", dict(
                stream_name=["count", "other"], ts=[2, 2], number=[4.0, 5.0], text=[None, None]))
        assert client.client.actor_checkpoint("a") == saved
        assert output(manager, "a", "other") == []


def test_retirement_drains_an_actor_transition_validated_before_the_block(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from acquirium.Storage.stream_lifecycle import StreamDeleting

    with epoch_server(tmp_path) as (manager, _, client):
        client.register_streams([dict(source_id="actor:a", stream_name="count", value_kind="numeric")])
        rows = dict(stream_name=["count"], ts=[0], number=[1.0], text=[None])
        validate, drain = manager._validate_refs, manager.lifecycle.drain
        ready, release, blocked = Event(), Event(), Event()

        def wait_after_validation(*args):
            result = validate(*args)
            ready.set()
            assert release.wait(15)
            return result

        def signal_drain(*args, **kwargs):
            blocked.set()
            return drain(*args, **kwargs)

        monkeypatch.setattr(manager, "_validate_refs", wait_after_validation)
        monkeypatch.setattr(manager.lifecycle, "drain", signal_drain)
        with ThreadPoolExecutor(2) as pool:
            first = pool.submit(commit_transition, manager, "a", "early", "first", rows)
            try:
                assert ready.wait(10)
                deletion = pool.submit(manager.delete_stream, source_id="actor:a", stream_name="count")
                assert blocked.wait(10) and not deletion.done()
                with pytest.raises(StreamDeleting):
                    commit_transition(manager, "a", "late", "second", rows)
            finally:
                release.set()
            first.result(timeout=10)
            assert deletion.result(timeout=30)["status"] == "deleted"
        assert output(manager, "a", "count") == []
        assert client.client.actor_checkpoint("a") == "first"

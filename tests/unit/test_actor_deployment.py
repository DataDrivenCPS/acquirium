"""Configured actors: encoded state checkpoints, reconciling, and loading [[actors]]."""

from contextlib import closing
import json
import logging
import pickle
import sys
from time import monotonic, sleep
from unittest.mock import Mock
from uuid import uuid4

import pytest

from acquirium.core import Core
from acquirium.internals.models import compute_stream_uri
from acquirium.Server import deployment
from acquirium.Server.actors import ActorSupervisor, checkpoint_stream
from acquirium.Server.config import load_target
from tests.epoch_helpers import readings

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


def output(core, actor, port):
    return readings(core.engine.snapshot(), str(compute_stream_uri(f"actor:{actor}", port)))


def wait_for(core, actor, port, minimum):
    deadline = monotonic() + 15
    while len(values := output(core, actor, port)) < minimum:
        assert monotonic() < deadline, f"{actor} published {values}"
        sleep(0.02)
    return values


def checkpoint(core, actor):
    values = readings(core.engine.snapshot(), checkpoint_stream(actor))
    return json.loads(values[0]) if values else None


def test_codec_state_is_stored_beside_its_checkpoint_and_resumes(tmp_path):
    path = actor_file(tmp_path)
    Bag = load_target(f"{path}:Bag")
    store = tmp_path / "actor-state" / "bag"
    with closing(Core(tmp_path / "actor.duckdb")) as core:
        actors = ActorSupervisor(core, directory=tmp_path)
        actors.start(Bag(name="bag"))
        try:
            wait_for(core, "bag", "size", 3)
        finally:
            actors.close(10)
        # Shutdown can interrupt the wait after a tick has been accepted.
        # Read its checkpoint and output only after that last tick publishes.
        core.wait_for(core.engine.status()["accepted"])
        # The checkpoint names the bytes; only the latest published bytes remain.
        saved = checkpoint(core, "bag")
        last = output(core, "bag", "size")[-1]
        assert saved["codec"] == "acquirium.ObjectCodecs:PickleCodec"
        assert saved["runtime"]["interpreter"][1:] == list(sys.version_info[:2])
        # Closing can interrupt a tick after it stored its bytes but before it
        # published; those unreferenced bytes are deleted when the actor restarts.
        blob = store / f"{saved['sha256']}.state"
        assert blob.stat().st_size == saved["size"]
        assert pickle.loads(blob.read_bytes()) == frozenset(range(int(last)))

    with closing(Core(tmp_path / "actor.duckdb")) as core:
        actors = ActorSupervisor(core, directory=tmp_path)
        actors.start(Bag(name="bag"))
        try:
            # The restarted actor decodes the committed set and keeps growing it.
            sizes = wait_for(core, "bag", "size", int(last) + 1)
            assert sizes[int(last)] == last + 1
        finally:
            actors.close(10)
        # Each commit deletes the earlier states. A tick interrupted by close
        # may leave its own bytes too: its checkpoint can still publish, so
        # they are kept until the next start has waited for it.
        latest = checkpoint(core, "bag")["sha256"]
        assert f"{latest}.state" in {path.name for path in store.glob("*.state")}
        assert len(list(store.glob("*.state"))) <= 2


def test_a_checkpoint_from_other_library_versions_stops_the_actor(tmp_path, monkeypatch, caplog):
    Bag = load_target(f"{actor_file(tmp_path)}:Bag")
    with closing(Core(tmp_path / "actor.duckdb")) as core:
        actors = ActorSupervisor(core, directory=tmp_path)
        actors.start(Bag(name="bag"))
        try:
            wait_for(core, "bag", "size", 1)
        finally:
            actors.close(10)
        # Match the restart barrier. A pending tick from the old worker can
        # otherwise look like an update by the rejected worker.
        core.wait_for(core.engine.status()["accepted"])
        committed = checkpoint(core, "bag")

        # Decoding with other versions could build the wrong objects, so the actor refuses.
        monkeypatch.setattr("acquirium.Server.actors._state_runtime",
                            lambda actor: {"interpreter": ["cpython", 2, 7], "distributions": {}})
        actors = ActorSupervisor(core, directory=tmp_path)
        with caplog.at_level(logging.ERROR, logger="acquirium.Server.actors"):
            actors.start(Bag(name="bag"))
            actors.workers["bag"].thread.join(10)
        assert not actors.workers["bag"].thread.is_alive()
        assert "was written with another runtime" in caplog.text
        assert checkpoint(core, "bag") == committed
        actors.close(1)


def test_a_state_over_the_size_limit_is_not_committed(tmp_path, caplog):
    Bag = load_target(f"{actor_file(tmp_path)}:Bag")
    with closing(Core(tmp_path / "actor.duckdb")) as core:
        # An empty frozenset pickles under the limit; one member does not fit.
        actors = ActorSupervisor(core, directory=tmp_path, max_state_bytes=len(pickle.dumps(frozenset(), protocol=5)))
        with caplog.at_level(logging.ERROR, logger="acquirium.Server.actors"):
            actors.start(Bag(name="bag"))
            deadline = monotonic() + 15
            while "actor_state_max_bytes" not in caplog.text:
                assert monotonic() < deadline
                sleep(0.02)
        actors.close(10)
        assert output(core, "bag", "size") == []


def test_reconcile_starts_restarts_and_removes_actors(tmp_path):
    path = actor_file(tmp_path)
    Counter = load_target(f"{path}:Counter")
    with closing(Core(tmp_path / "actor.duckdb")) as core:
        actors = ActorSupervisor(core, directory=tmp_path)
        try:
            result = actors.reconcile([Counter(name="a"), Counter(name="b")])
            assert (result["added"], result["removed"]) == (["a", "b"], [])
            wait_for(core, "b", "count", 2)
            first = actors.workers["a"]

            # A dry run reports the removal and changes nothing.
            assert actors.reconcile([Counter(name="a")], dry_run=True)["removed"] == ["b"]
            assert set(actors.workers) == {"a", "b"}

            # Removing b deletes its checkpoint; the unchanged a keeps running.
            result = actors.reconcile([Counter(name="a")])
            assert (result["removed"], result["kept"]) == (["b"], ["a"])
            assert actors.workers["a"] is first and "b" not in actors.workers
            assert checkpoint(core, "b") is None
            assert not (tmp_path / "actor-state" / "b").exists()

            # Editing the file restarts a from its committed count.
            count = wait_for(core, "a", "count", 2)[-1]
            path.write_text(ACTORS + "\n# edited\n")
            Edited = load_target(f"{path}:Counter")
            assert actors.reconcile([Edited(name="a")])["changed"] == ["a"]
            assert actors.workers["a"] is not first
            counts = wait_for(core, "a", "count", int(count) + 2)
            assert counts == list(range(1, len(counts) + 1))
        finally:
            actors.close(10)

        # After a restart, an actor left out of the configuration is still removed.
        actors = ActorSupervisor(core, directory=tmp_path)
        try:
            assert actors.reconcile([])["removed"] == ["a"]
            assert checkpoint(core, "a") is None
        finally:
            actors.close(10)


def test_reload_installs_nothing_when_an_entry_fails(tmp_path):
    path = actor_file(tmp_path)
    config = {"__config_dir": str(tmp_path), "actors": [
        {"spec": f"{path.name}:single"},
        {"spec": f"{path.name}:missing"},
    ]}
    manager, actors = Mock(), Mock()
    with pytest.raises(ValueError, match=r"\[\[actors\]\] .*:missing"):
        deployment.reload(manager, actors, config)
    manager.apply_transforms.assert_not_called()
    actors.reconcile.assert_not_called()
    manager.register_streams.assert_not_called()


def test_reload_refuses_entry_keys_besides_spec(tmp_path):
    path = actor_file(tmp_path)
    config = {"__config_dir": str(tmp_path), "actors": [{"spec": f"{path.name}:single", "limit": 3}]}
    manager, actors = Mock(), Mock()
    with pytest.raises(ValueError, match=r"unknown key\(s\) limit"):
        deployment.reload(manager, actors, config)
    actors.reconcile.assert_not_called()


def test_reload_installs_listed_instances_and_registers_outputs(tmp_path):
    path = actor_file(tmp_path)
    config = {"__config_dir": str(tmp_path), "actors": [{"spec": f"{path.name}:counters"}]}
    manager, actors = Mock(), Mock()
    manager.apply_transforms.return_value = {}
    actors.reconcile.return_value = {"added": ["a", "b"]}
    result = deployment.reload(manager, actors, config)
    assert result["actors"] == {"added": ["a", "b"]}
    manager.register_streams.assert_called_once_with([
        {"source_id": f"actor:{name}", "stream_name": "count", "value_kind": "numeric"} for name in ("a", "b")
    ])
    manager.apply_transforms.assert_called_once_with([])
    # The dry run first checks the actors; the real reconcile follows the transforms.
    assert [call.kwargs.get("dry_run", False) for call in actors.reconcile.call_args_list] == [True, False]

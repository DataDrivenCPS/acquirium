"""Timer handlers, snapshot isolation, and actor recovery.

Each test runs an actor's runner on a thread against an in-process server,
over the same HTTP routes its child process uses.
"""

from datetime import timedelta
import json
from queue import Queue
from threading import Event
from time import monotonic, sleep

import pandas as pd
import pytest

import acquirium as aq
from acquirium.actor_runner import ActorRunner
from acquirium.internals.internals_namespaces import ACQUIRIUM_ATTR_NS, S223
from acquirium.internals.models import MAX_REQUEST_ROWS, compute_stream_uri
from tests.epoch_helpers import epoch_server, readings, run_actor


@pytest.mark.parametrize("interval", [pd.Timedelta("1ns"), pd.Timedelta("1001ns")],
                         ids=["smaller-than-a-microsecond", "fractional-microseconds"])
def test_actor_rejects_timers_the_scheduler_cannot_represent(interval):
    class TooFast(aq.Actor):
        timers = {"sample": interval}

        def initial_state(self):
            return None

        def on_timer(self, tick):
            return aq.Transition(None, {})

    with pytest.raises(ValueError, match="microsecond precision"):
        TooFast(name="too-fast")


def test_rejected_transition_keeps_the_actor_running(tmp_path):
    observed = Queue()

    class Writer(aq.Actor):
        outputs = {"out": aq.Output()}
        timers = {"sample": timedelta(milliseconds=250)}

        def initial_state(self):
            self.attempts = 0
            return 0

        def on_timer(self, tick):
            self.attempts += 1
            observed.put(self.state)
            if self.attempts == 1:
                # The saved state adds one row, putting this request over the limit.
                return aq.Transition(100, {"out": [(i, 100) for i in range(MAX_REQUEST_ROWS)]})
            if self.attempts == 2:
                return aq.Transition(101, {"out": [(0, float("nan"))]})
            return aq.Transition(self.state + 1, {"out": [(tick.scheduled_at, self.state + 1)]})

    actor = Writer(name="oversized")
    with epoch_server(tmp_path) as (manager, _, client), run_actor(actor, client, tmp_path):
        # The server and client rejections both leave the state at zero.
        assert [observed.get(timeout=10) for _ in range(4)] == [0, 0, 0, 1]
        output = str(compute_stream_uri(actor.source_id, "out"))
        assert readings(manager.core.engine.snapshot(), output, end=MAX_REQUEST_ROWS) == []


def test_timer_uses_a_pinned_snapshot_and_resumes_committed_state(tmp_path):
    started = Event()
    release = Event()
    initializations = []

    class Counter(aq.Actor):
        inputs = ("input",)
        outputs = {"seen": aq.Output(), "count": aq.Output()}
        timers = {"sample": "250ms"}

        def initial_state(self):
            initializations.append(True)
            return 0

        def on_timer(self, tick):
            # Let the test correct the reading after this tick pins its epoch.
            started.set()
            assert release.wait(15)
            observed = tick.snapshot.read("input")["value"].item()
            count = self.state + 1
            return aq.Transition(count, {
                "seen": [(tick.scheduled_at, observed)],
                "count": [(tick.scheduled_at, count)],
            })

    source = aq.Stream.from_source("test", "actor-input")
    count_stream = str(compute_stream_uri("actor:counter", "count"))
    seen_stream = str(compute_stream_uri("actor:counter", "seen"))
    checkpoint = "urn:acquirium:actor-state:counter"

    def write(manager, value):
        """Publish a value at the same input timestamp on every call."""
        manager.core.wait(manager.insert_timeseries_batch(
            "test", {"actor-input": [(0, value)]}, request_id=str(value),
        ).receipt)

    def wait_for_count(manager, minimum):
        """Read committed counter values once enough timer ticks have published."""
        deadline = monotonic() + 15
        while monotonic() < deadline:
            counts = readings(manager.core.engine.snapshot(), count_stream)
            if len(counts) >= minimum:
                return counts
            sleep(0.02)
        raise AssertionError("timer did not publish enough output")

    with epoch_server(tmp_path) as (manager, _, client):
        # Seed the input and start a timer that publishes the value it sees and its count.
        client.register_streams([dict(source_id="test", stream_name="actor-input", value_kind="numeric")])
        write(manager, 2)
        try:
            with run_actor(Counter(name="counter", inputs={"input": source}), client, tmp_path):
                assert started.wait(15)
                write(manager, 4)  # Publish while the first handler is blocked.
                assert not readings(manager.core.engine.snapshot(), count_stream)
                release.set()
                wait_for_count(manager, 2)
        finally:
            release.set()
        # The first handler saw 2, the next saw the correction, and the saved
        # checkpoint contains the same count as the last committed output.
        snapshot = manager.core.wait_for(manager.core.engine.status()["accepted"])
        assert readings(snapshot, seen_stream)[:2] == [2, 4]
        last_count = readings(snapshot, count_stream)[-1]
        assert json.loads(readings(snapshot, checkpoint)[0])["state"] == last_count
        del snapshot

    with epoch_server(tmp_path) as (manager, _, client):
        # Reopen the same store: the next tick continues the saved count.
        with run_actor(Counter(name="counter", inputs={"input": source}), client, tmp_path):
            counts = wait_for_count(manager, int(last_count) + 1)
            assert counts[int(last_count)] == last_count + 1
            assert initializations == [True]


def test_timer_queries_keep_the_initial_graph_bindings_metadata_and_readings(tmp_path):
    started, release = Event(), Event()
    observed = Queue()

    class ReadProbes(aq.Actor):
        inputs = ("tank_probes", "reference", "missing")
        timers = {"sample": timedelta(milliseconds=250)}

        def initial_state(self):
            return None

        def on_timer(self, tick):
            # Read only after the test edits the inputs; the snapshot keeps the tick's view.
            started.set()
            assert release.wait(15)
            direct = tick.snapshot.read("tank_probes", start=1000, end=2000)
            missing = tick.snapshot.read("missing")
            assert missing.is_empty() and missing.schema == direct.schema
            observed.put((
                tick.snapshot.graph_revision,
                tick.snapshot.epoch,
                tick.snapshot.metadata("tank_probes"),
                direct,
                tick.snapshot.read("reference", start=1000, end=2000),
            ))
            return aq.Transition(None)

    def write(manager, probe, request_id, value):
        """Publish a reading in the test window and a sentinel at its excluded end."""
        manager.core.wait(manager.insert_timeseries_batch(
            "probes", {probe: [(1000, value), (2000, 99)]}, request_id=request_id,
        ).receipt)

    def assign(manager, moving_tank, calibration_version):
        """Replace the tank assignments and optional calibration metadata."""
        calibration = (
            f"<urn:probe:stable> <{ACQUIRIUM_ATTR_NS}calibration_version> {calibration_version} ."
            if calibration_version is not None else ""
        )
        manager.insert_graph(f"""
            <urn:tank:{moving_tank}> <{S223.hasProperty}> <urn:probe:moving> .
            <urn:tank:A> <{S223.hasProperty}> <urn:probe:stable>, <urn:probe:unwritten> .
            {calibration}
        """, source_id="probe-assignment", replace=True)

    with epoch_server(tmp_path) as (manager, _, client):
        # A query for tank A initially finds a moving probe, a stable probe,
        # and a registered probe with no readings yet.
        client.register_streams([
            dict(source_id="probes", stream_name=probe, value_kind="numeric", property_uri=f"urn:probe:{probe}")
            for probe in ("moving", "stable", "unwritten")
        ])
        assign(manager, "A", 1)
        write(manager, "moving", "moving-original", 10)
        write(manager, "stable", "stable-original", 20)
        moving = str(compute_stream_uri("probes", "moving"))
        stable = str(compute_stream_uri("probes", "stable"))
        query = client.query().entity(uri="urn:tank:A", alias="tank").measurement(
            alias="probe", include_connection_points=False,
        ).include("calibration_version", of="probe")
        assert query.metadata().height == 3  # Prime the declaration's client cache.
        actor = ReadProbes(
            name="probe-reader",
            inputs={
                "tank_probes": query,
                "reference": aq.Stream(stable),
                "missing": client.query().measurement(uri="urn:probe:missing"),
            },
        )
        try:
            with run_actor(actor, client, tmp_path):
                assert started.wait(15)
                # Move the first probe away, delete the calibration attribute, and
                # correct the stable reading while the first timer is paused.
                assign(manager, "B", None)
                write(manager, "stable", "stable-correction", 21)
                release.set()
                first, second = observed.get(timeout=15), observed.get(timeout=15)
        finally:
            release.set()

        # Reads keep the first tick's view and see the edits on the next tick.
        # The deleted optional attribute is still a readable column.
        first_revision, first_epoch, first_meta, first_read, first_reference = first
        second_revision, second_epoch, second_meta, second_read, second_reference = second
        assert second_revision > first_revision
        assert second_epoch > first_epoch
        assert first_meta.height == 3
        assert second_meta.height == 2
        assert first_meta["probe.calibration_version"].drop_nulls().to_list() == [1]
        assert second_meta["probe.calibration_version"].is_null().all()
        assert dict(first_read.select("stream_uri", "value").iter_rows()) == {moving: 10, stable: 20}
        assert dict(second_read.select("stream_uri", "value").iter_rows()) == {stable: 21}
        assert first_reference["value"].to_list() == [20]
        assert second_reference["value"].to_list() == [21]


def test_actor_handles_relevant_graph_changes_before_using_new_bindings(tmp_path, monkeypatch):
    clock_ready, timer_started, release = Event(), Event(), Event()
    release_change = Event()
    observations = Queue()
    hour = 3_600_000_000_000
    now = 0

    def clock_ns():
        # Let the scheduler sample zero for its first deadline before we advance it.
        sampled = now
        clock_ready.set()
        return sampled

    monkeypatch.setattr("acquirium.actor_runner.clock_ns", clock_ns)
    # The fake clock never reaches a deadline, so graph polls must wake the actor.
    monkeypatch.setattr(ActorRunner, "graph_poll_interval", 0.1)

    class WatchProbes(aq.Actor):
        inputs = ("tank_probe", "other")
        outputs = {"changed": aq.Output()}
        timers = {"sample": timedelta(hours=1)}

        def initial_state(self):
            return 0

        def on_timer(self, tick):
            timer_started.set()
            assert release.wait(15)
            value = tick.snapshot.read("tank_probe")["value"].item()
            observations.put(("timer", tick.snapshot.graph_revision, value, self.state))
            return aq.Transition(self.state)

        def on_graph_change(self, change: aq.GraphChange):
            assert change.snapshot.graph_revision == change.new_revision
            assert tuple(change.inputs) == ("tank_probe",)
            probe = change.inputs["tank_probe"]
            observations.put((
                "change", change.old_revision, change.new_revision, probe.added_streams, probe.removed_streams,
                probe.old_metadata["probe.calibration_version"].item(),
                probe.new_metadata["probe.calibration_version"].item(),
                change.snapshot.read("tank_probe")["value"].item(), self.state,
            ))
            if probe.added_streams:
                assert release_change.wait(15)
            return aq.Transition(self.state + 1, {"changed": [(change.new_revision, self.state + 1)]})

    with epoch_server(tmp_path) as (manager, _, client):
        # Both probes have readings. The graph decides which one the actor sees.
        client.register_streams([
            dict(source_id="probes", stream_name=probe, property_uri=f"urn:probe:{probe}", value_kind="numeric")
            for probe in ("first", "second")
        ])
        for probe, value in (("first", 10), ("second", 20)):
            manager.core.wait(manager.insert_timeseries_batch("probes", {probe: [(1000, value)]}, request_id=probe).receipt)

        def assign(probe, version):
            """Assign the tank's probe and return the updated graph revision."""
            calibration = (
                f"<urn:probe:{probe}> <{ACQUIRIUM_ATTR_NS}calibration_version> {version} ."
                if version is not None else ""
            )
            manager.insert_graph(f"""
                <urn:tank:A> <{S223.hasProperty}> <urn:probe:{probe}> .
                {calibration}
            """, source_id="probe-assignment", replace=True)
            return manager.graph_store.graph_status()["source_version"]

        def unrelated(value):
            """Publish a graph edit outside the actor's input query."""
            manager.insert_graph(
                f"<urn:unrelated> <urn:label> {value} .", source_id="unrelated", replace=True,
            )
            return manager.graph_store.graph_status()["source_version"]

        assign("first", 1)
        query = client.query().entity(uri="urn:tank:A", alias="tank").measurement(
            alias="probe", include_connection_points=False,
        ).include("calibration_version", of="probe")
        actor = WatchProbes(
            name="watch-probes",
            inputs={"tank_probe": query, "other": client.query().measurement(uri="urn:probe:missing")},
        )
        first = str(compute_stream_uri("probes", "first"))
        second = str(compute_stream_uri("probes", "second"))
        with run_actor(actor, client, tmp_path) as runner:

            def advance_clock(timestamp):
                """Wake the scheduler after moving the test clock to a timer deadline."""
                nonlocal now
                now = timestamp
                runner.wake.set()

            try:
                assert clock_ready.wait(15)
                initial_revision = unrelated(1)
                advance_clock(hour)
                assert timer_started.wait(15)
                # Move the probe while the first timer is still reading its original view.
                moved_revision = assign("second", 2)
                assert observations.empty()
                now = 2 * hour  # A timer is due when the graph change is dispatched.
                release.set()
                assert observations.get(timeout=15) == ("timer", initial_revision, 10, 0)
                assert observations.get(timeout=15) == (
                    "change", initial_revision, moved_revision, (second,), (first,), 1, 2, 20, 0,
                )
                # Change calibration during the callback. The due timer gets the
                # bindings just delivered before the next callback sees the new metadata.
                metadata_revision = assign("second", 3)
                release_change.set()
                assert observations.get(timeout=15) == ("timer", moved_revision, 20, 1)
                assert observations.get(timeout=15) == (
                    "change", moved_revision, metadata_revision, (), (), 2, 3, 20, 1,
                )

                # The unrelated edit advances the graph revision without a callback.
                unrelated_revision = unrelated(2)
                advance_clock(3 * hour)
                assert observations.get(timeout=15) == ("timer", unrelated_revision, 20, 2)

                # The fake clock stays frozen, so publication must wake the actor.
                removed_revision = assign("second", None)
                assert observations.get(timeout=15) == (
                    "change", unrelated_revision, removed_revision, (), (), 3, None, 20, 2,
                )
                final_revision = unrelated(3)
                advance_clock(4 * hour)
                assert observations.get(timeout=15) == ("timer", final_revision, 20, 3)
            finally:
                release.set()
                release_change.set()

        output = str(compute_stream_uri(actor.source_id, "changed"))
        # Only the three relevant changes published an output.
        assert readings(manager.core.engine.snapshot(), output) == [1, 2, 3]


def test_deferred_inputs_keep_requested_order_repeated_labels_and_exact_bounds():
    import polars as pl
    from unittest.mock import Mock, call
    from acquirium.actors import InputSnapshot, _BoundInput

    client = Mock()
    client.timeseries_df_many.return_value = pl.DataFrame({
        "uri": ["a", "b", "a"], "ts": pl.Series([1, 2, 3], dtype=pl.Datetime("ns", "UTC")),
        "number": [1., None, 3.], "text": [None, "fault", None],
    })
    snapshot = InputSnapshot(client, 23, {
        "two": _BoundInput(("b", "a", "b"), pl.DataFrame(), view="stored"),
        "one": _BoundInput(("a",)),
        "shared": _BoundInput(("a", "b"), pl.DataFrame(), view="stored"),
        "empty": _BoundInput((), pl.DataFrame()),
    })
    query = snapshot.query("two", "empty", "one", "two", "shared")
    client.timeseries_df_many.assert_not_called()
    data = query.dataframe(start=1, end=4)
    assert data["input"].to_list() == ["two"] * 4 + ["one"] * 2 + ["shared"] * 3
    assert data["stream_uri"].to_list() == ["b", "a", "a", "b", "a", "a", "a", "a", "b"]
    assert data["time"].dt.epoch("ns").to_list() == [2, 1, 3, 2, 1, 3, 1, 3, 2]
    assert data["text"].drop_nulls().to_list() == ["fault"] * 3
    assert client.timeseries_df_many.call_args_list == [
        call(uris, view=view, epoch=23, start_ns=1, end_ns=4, value_mode="typed")
        for uris, view in [(["b", "a"], "stored"), (["a"], "canonical")]
    ]
    assert snapshot.read(["two", "empty", "one", "shared"], start=1, end=4).equals(data)
    with pytest.raises(ValueError, match="at least one input"):
        snapshot.read([])
    assert snapshot.query("empty").dataframe().schema == data.schema


def test_lost_transition_reply_retries_one_payload_then_waits_for_publication(tmp_path):
    from unittest.mock import Mock
    from requests import ConnectionError
    from acquirium.actor_runner import ActorRunner

    client = Mock()
    client.actor_commit.side_effect = [ConnectionError("reply lost"), {"published": False, "sequence": 8}]
    client.engine_status.side_effect = [{"applied": 7, "fault": None}, {"applied": 8, "fault": None}]
    class Probe(aq.Actor):
        timers = {"tick": "1s"}

        def initial_state(self):
            return 0

        def on_timer(self, tick):
            return aq.Transition(1)

    runner = ActorRunner(Probe(name="probe"), client, tmp_path / "probe")
    assert runner._commit("tick-1", "saved", {"number": [1.]})
    first, retry = client.actor_commit.call_args_list
    assert first == retry
    assert client.engine_status.call_count == 2
    client.wait.assert_not_called()


def test_clock_jumps_dispatch_only_the_latest_due_tick_in_time_and_name_order(tmp_path, monkeypatch):
    """Restore a committed tick, skip it after a clock reset, then advance two timers."""
    from unittest.mock import Mock
    from acquirium import actor_runner

    class Timers(aq.Actor):
        timers = {"b": "2s", "a": "2s", "c": "3s"}

        def initial_state(self):
            raise AssertionError("expected a restored checkpoint")

        def on_timer(self, tick):
            return aq.Transition(self.state + 1)

    client = Mock()
    client.actor_checkpoint.return_value = json.dumps({"state": 5, "timers": {"a": 4_000_000_000}})
    client.actor_commit.return_value = {"published": True}
    client.engine_snapshot.return_value = {"epoch": 23}
    runner = actor_runner.ActorRunner(Timers(name="timers"), client, tmp_path / "timers")
    runner.setup()
    now = 0
    jumps = iter([5, 1, 12])

    def advance(_timeout):
        nonlocal now
        now = next(jumps, None)
        if now is None:
            runner.stop()

    monkeypatch.setattr(actor_runner, "clock_ns", lambda: now * 1_000_000_000)
    monkeypatch.setattr(runner.wake, "wait", advance)
    runner.run()
    calls = client.actor_commit.call_args_list
    assert [call.args[1] for call in calls] == [
        "c:3000000000", "b:4000000000", "a:12000000000", "b:12000000000", "c:12000000000",
    ]
    assert [json.loads(call.args[2])["state"] for call in calls] == [6, 7, 8, 9, 10]
    assert client.engine_snapshot.call_count == len(calls)

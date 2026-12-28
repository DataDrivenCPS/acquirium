"""Check declaration conflicts across preview, reload and restart."""

import json
import re
from contextlib import closing, contextmanager
from pathlib import Path

import pytest
from typer.testing import CliRunner

import acquirium as aq
from acquirium import cli
from acquirium.Client.client import ReloadError
from acquirium.core import Core
from acquirium.internals.models import compute_stream_uri
from acquirium.Server.actors import checkpoint_stream
from acquirium.transforms import output_reference
from tests.epoch_helpers import readings

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("separate_server")]

SECOND = 1_000_000_000
TRANSFORM, ACTOR, HEARTBEAT = "clean_temperature", "model_trainer", "heartbeat"
DOUBLED = output_reference(TRANSFORM, TRANSFORM, "doubled")

CLEANING = f'''import acquirium as aq


class Doubled(aq.Transform):
    inputs = ("reading",)
    outputs = {{"doubled": aq.Output()}}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        return {{"doubled": inputs["reading"]["value"][0] * 2}}


cleaner = Doubled(name="{TRANSFORM}", inputs={{"reading": aq.Stream.from_source("lab", "temperature")}})
'''

COUNTER = '''import acquirium as aq


class Counter(aq.Actor):
    """Checkpoint the number of ticks."""

    outputs = {"count": aq.Output()}
    timers = {"tick": "100ms"}

    def initial_state(self):
        return 0

    def on_timer(self, tick):
        return aq.Transition(self.state + 1, {"count": [(tick.scheduled_at, self.state + 1)]})


'''


def write(directory, relative, source):
    path = directory / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source)
    return relative


def configure(directory, version=None, *, transforms=(), actors=()):
    """Write acquirium.toml listing these [[transforms]] and [[actors]] specs."""
    if version:
        cleaner, trainer = version
        transforms = [cleaner, *transforms]
        actors = [trainer, *actors]
    config = directory / "acquirium.toml"
    text = '[server]\ndata_dir = "data"\nexact_only = true\n'
    text += "".join(f"\n[[transforms]]\nspec = {json.dumps(spec)}\n" for spec in transforms)
    text += "".join(f"\n[[actors]]\nspec = {json.dumps(spec)}\n" for spec in actors)
    config.write_text(text)
    return config


def counts(client, actor):
    """The counts an actor has published, in order."""
    frame = client.client.timeseries_df(str(compute_stream_uri(f"actor:{actor}", "count")))
    return frame["value"].to_list()


def wait_for_count(client, actor, minimum):
    """Poll until the actor's timer has published ``minimum`` counts (at 100 ms each)."""
    import time

    deadline = time.monotonic() + 30
    while len(values := counts(client, actor)) < minimum:
        assert time.monotonic() < deadline, f"{actor} published {values}"
        time.sleep(0.05)
    return values


def plan(client):
    return client.engine_snapshot()["plan"]


@contextmanager
def server(config):
    try:
        yield aq.init(config, timeout=180)
    finally:
        aq.shutdown()


def declarations(directory, folder, factor=None, prefix=""):
    """Write a transform and actor, optionally sharing a local scaling factor."""
    cleaner = CLEANING
    counter = COUNTER
    if factor is not None:
        write(directory, f"{folder}/factors.py", f"FACTOR = {factor}\n")
        helper = "from factors import FACTOR\n"
        cleaner = helper + CLEANING.replace("* 2", "* FACTOR")
        counter = helper + COUNTER.replace("tick.scheduled_at, self.state + 1", "tick.scheduled_at, FACTOR")
    trainer = counter + f'trainer = Counter(name="{ACTOR}")\n'
    return (write(directory, f"{folder}/{prefix}cleaning.py", cleaner) + ":cleaner",
            write(directory, f"{folder}/{prefix}training.py", trainer) + ":trainer")


def preview_conflicts(client, current, proposed):
    """Preview must identify both file moves without changing the installed plan."""
    cleaner, trainer = current
    new_cleaner, new_trainer = proposed
    installed = plan(client)
    conflicts = client.reload(dry_run=True)["conflicts"]
    assert conflicts == [
        {"kind": "actor", "name": ACTOR, "installed": trainer, "proposed": new_trainer},
        {"kind": "transform", "name": TRANSFORM, "installed": cleaner, "proposed": new_cleaner},
    ]
    assert plan(client) == installed
    return conflicts


def test_conflicting_reload_is_refused_until_acknowledged(tmp_path):
    v1 = declarations(tmp_path, "v1")
    v2 = declarations(tmp_path, "v2", prefix="new_")
    config = configure(tmp_path, v1)
    with server(config) as client:
        client.register_streams([{"source_id": "lab", "stream_name": "temperature", "value_kind": "numeric"}])
        client.insert_timeseries("lab", "temperature", [(0, 21.0), (SECOND, 22.0)])
        wait_for_count(client, ACTOR, 2)
        installed = plan(client)

        configure(tmp_path, v2)
        conflicts = preview_conflicts(client, v1, v2)

        # Rejection leaves the current actor running.
        before = len(counts(client, ACTOR))
        with pytest.raises(ReloadError) as refused:
            client.reload()
        report = refused.value.report
        assert (report["error"], report["stage"]) == ("declaration_conflict", "rejected")
        assert report["conflicts"] == conflicts
        assert report["deployment"] == {"transforms": [TRANSFORM], "pending": False,
                                        "actors": {"running": [ACTOR], "stopped": []}}
        assert "acquirium reload --allow-replacement" in str(refused.value)
        assert plan(client) == installed
        wait_for_count(client, ACTOR, before + 2)

        # The CLI shows the same conflicts as text on stderr, and as JSON on stdout.
        address = ["--server-url", "127.0.0.1", "--server-port", client.client.base_url.rsplit(":", 1)[1]]
        text = CliRunner().invoke(cli.app, ["reload", *address])
        assert text.exit_code == 1
        assert "Declaration conflicts" in text.output
        assert re.search(r"Transform\s+clean_temperature\s+Installed\s+v1/cleaning.py:cleaner"
                         r"\s+Proposed\s+v2/new_cleaning.py:cleaner", text.output)
        assert "acquirium reload --allow-replacement" in text.output
        document = CliRunner().invoke(cli.app, ["reload", "--json", *address])
        assert document.exit_code == 1
        assert json.loads(document.stdout)["conflicts"] == conflicts

        # A failing install with the acknowledgment records no new location.
        bad = write(tmp_path, "v2/broken.py", "raise RuntimeError('typo')\n") + ":x"
        configure(tmp_path, v2, transforms=[bad])
        with pytest.raises(ReloadError) as broken:
            client.reload(allow_replacement=True)
        assert broken.value.report["declaration"]["location"] == bad
        assert broken.value.report["declaration"]["line"] == 1
        configure(tmp_path, v2)
        assert client.reload(dry_run=True)["conflicts"] == conflicts

        # Moving unchanged code keeps the calculation and actor state.
        accepted = client.reload(allow_replacement=True)
        assert accepted["conflicts"] == conflicts
        assert accepted["actors"]["kept"] == [ACTOR]
        replaced = plan(client)
        assert replaced["instances"] == installed["instances"]
        assert ([row["definition"] for row in replaced["templates"]]
                == [row["definition"] for row in installed["templates"]])
        assert replaced["templates"][0]["annotations"]["location"] == "v2/new_cleaning.py:cleaner"
        values = wait_for_count(client, ACTOR, len(counts(client, ACTOR)) + 1)
        assert values == list(range(1, len(values) + 1))

        # Approval applies once. Switching back requires another approval.
        assert client.reload()["conflicts"] == []
        configure(tmp_path, v1)
        preview_conflicts(client, v2, v1)

        # Two declarations of one name in a proposal are refused even with the acknowledgment.
        configure(tmp_path, v2, transforms=[v1[0]])
        with pytest.raises(ReloadError) as duplicate:
            client.reload(allow_replacement=True)
        assert duplicate.value.report["error"] == "duplicate_declaration"
        assert "v1/cleaning.py:cleaner" in str(duplicate.value)
        assert plan(client) == replaced

        # Removing both forgets their locations, so anyone may reuse the names.
        configure(tmp_path)
        client.reload()
        configure(tmp_path, v1)
        result = client.reload()
        assert result["conflicts"] == [] and result["transforms"]["added"] == [TRANSFORM]
        assert result["actors"]["added"] == [ACTOR]

        # Equivalent spellings of one file are one location.
        configure(tmp_path, ("./v1//cleaning.py:cleaner", f"{tmp_path}/v1/training.py:trainer"))
        assert client.reload()["conflicts"] == []


def checkpoints(directory):
    """The actors' committed checkpoint texts, read from the stopped server's store."""
    with closing(Core(directory / "data" / "escapement")) as core:
        snapshot = core.engine.snapshot()
        return {name: readings(snapshot, checkpoint_stream(name)) for name in (ACTOR, HEARTBEAT)}


def test_startup_conflict_keeps_transforms_and_stops_every_actor(tmp_path):
    v1 = declarations(tmp_path, "v1")
    v2 = declarations(tmp_path, "v2")
    beat = COUNTER + f'beat = Counter(name="{HEARTBEAT}")\n'
    heartbeat = write(tmp_path, "shared/heartbeat.py", beat) + ":beat"
    config = configure(tmp_path, v1, actors=[heartbeat])
    with server(config) as client:
        client.register_streams([{"source_id": "lab", "stream_name": "temperature", "value_kind": "numeric"}])
        client.insert_timeseries("lab", "temperature", [(0, 21.0)])
        wait_for_count(client, ACTOR, 3)
        wait_for_count(client, HEARTBEAT, 3)
        installed = plan(client)
    saved = checkpoints(tmp_path)
    assert all(saved.values())

    # The heartbeat is unchanged but must stop along with the conflicting actor.
    configure(tmp_path, v2, actors=[heartbeat])
    with server(config) as client:
        status = client.client.startup_status()
        assert status["installed"] and not status["resolved"]
        failure = status["failure"]
        assert (failure["error"], failure["stage"]) == ("declaration_conflict", "rejected")
        assert [(item["kind"], item["name"]) for item in failure["conflicts"]] == [
            ("actor", ACTOR), ("transform", TRANSFORM)]
        # The installed transform was recovered; every configured actor is stopped.
        assert status["deployment"] == {"transforms": [TRANSFORM], "pending": False,
                                        "actors": {"running": [], "stopped": [HEARTBEAT, ACTOR]}}
        assert plan(client) == installed
        log = (tmp_path / "data" / ".runtime" / "server.log").read_text()
        assert "The server started without installing its configuration" in log
        assert "v2/cleaning.py:cleaner" in log and "Actors stopped" in log
    # Nothing ran: both checkpoints, with their timer progress, are as they were.
    assert checkpoints(tmp_path) == saved

    # Restart again, then accept the replacement on reload: both actors
    # resume from their checkpoints, the trainer counting on from its state.
    with server(config) as client:
        assert client.client.startup_status()["failure"]["conflicts"]
        last = json.loads(saved[ACTOR][0])["state"]
        result = client.reload(allow_replacement=True)
        assert result["actors"]["restarted"] == [HEARTBEAT, ACTOR]
        assert result["actors"]["kept"] == []
        assert client.client.startup_status()["resolved"]
        values = wait_for_count(client, ACTOR, last + 2)
        assert values == list(range(1, len(values) + 1))
        assert plan(client)["instances"] == installed["instances"]

    # The accepted locations survive restart.
    with server(config) as client:
        status = client.client.startup_status()
        assert status["failure"] is None and status["error"] is None
        assert status["deployment"]["actors"] == {"running": [HEARTBEAT, ACTOR], "stopped": []}


def test_invalid_declarations_report_the_first_entry_and_what_remains(tmp_path):
    good = [write(tmp_path, "good_cleaning.py", CLEANING) + ":cleaner"]
    config = configure(tmp_path, transforms=good)
    with server(config) as client:
        installed = plan(client)
        # Two invalid entries: the first one listed is the one reported.
        first = write(tmp_path, "first_bad.py", "x = 1\n\ndef broken(:\n    pass\n") + ":x"
        second = write(tmp_path, "second_bad.py", "raise RuntimeError('second')\n") + ":x"
        configure(tmp_path, transforms=good + [first, second])
        with pytest.raises(ReloadError) as error:
            client.reload()
        declaration = error.value.report["declaration"]
        assert (declaration["kind"], declaration["location"], declaration["line"]) == ("transform", first, 3)
        assert declaration["error"].startswith("SyntaxError")
        assert declaration["config"] == str(config)
        assert declaration["remedy"] == "fix the syntax error at the line shown"
        assert error.value.report["stage"] == "rejected"
        assert error.value.report["deployment"]["transforms"] == [TRANSFORM]
        assert plan(client) == installed

        # A binding error names the transform, its input and scope, and what was expected.
        kind = "http://qudt.org/vocab/quantitykind/Temperature"
        ambiguous = write(tmp_path, "ambiguous.py", CLEANING.replace(
            'aq.Stream.from_source("lab", "temperature")', f'aq.Query().measurement(quantity_kind="{kind}")'
        ).replace(TRANSFORM, "lab_mean")) + ":cleaner"
        client.register_streams([{"source_id": "lab", "stream_name": name, "value_kind": "numeric",
                                  "quantity_kind": kind} for name in ("probe_1", "probe_2")])
        configure(tmp_path, transforms=good + [ambiguous])
        with pytest.raises(ReloadError) as error:
            client.reload()
        declaration = error.value.report["declaration"]
        assert (declaration["kind"], declaration["name"], declaration["input"]) == ("transform", "lab_mean", "reading")
        assert declaration["scope"] == "lab_mean"
        assert declaration["expected"] == "an ordinary input matches exactly one measurement for each scope"
        assert declaration["line"] == CLEANING.splitlines().index(
            next(line for line in CLEANING.splitlines() if line.startswith("cleaner ="))) + 1
        assert plan(client) == installed

        # The CLI prints the same entry, line and remedy.
        address = ["--server-url", "127.0.0.1", "--server-port", client.client.base_url.rsplit(":", 1)[1]]
        text = CliRunner().invoke(cli.app, ["reload", *address]).output
        assert "Reload rejected. Nothing was changed." in text
        assert "ambiguous.py:cleaner" in text and "Input" in text and "reading" in text
        log = (tmp_path / "data" / ".runtime" / "server.log").read_text()
        assert "ambiguous.py:cleaner" in log and "Reload rejected" in log


UNRELATED = '''import acquirium as aq


class PlusOne(aq.Transform):
    inputs = ("reading",)
    outputs = {"plus_one": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        return {"plus_one": inputs["reading"]["value"][0] + 1}


unrelated = PlusOne(name="unrelated", inputs={"reading": aq.Stream.from_source("lab", "temperature")})
'''


def built(client, ref):
    """``ref``'s values once every accepted request has published and built."""
    client.wait({"sequence": client.engine_status()["accepted"]}, built=True, timeout=120)
    return client.client.timeseries_df(ref)["value"].to_list()


def factor_now(client):
    """Read the first tick after the reload."""
    return wait_for_count(client, ACTOR, len(counts(client, ACTOR)) + 1)[-1]


def test_same_named_files_in_other_directories_replace_on_a_running_server(tmp_path):
    """Each version loads its own factors.py, including after a restart."""
    plus_one = output_reference("unrelated", "unrelated", "plus_one")
    v1 = declarations(tmp_path, "v1", 2)
    v2 = declarations(tmp_path, "v2", 3)
    unrelated = write(tmp_path, "shared/unrelated.py", UNRELATED) + ":unrelated"

    def select(version):
        return configure(tmp_path, version, transforms=[unrelated])

    config = select(v1)
    with server(config) as client:
        client.register_streams([{"source_id": "lab", "stream_name": "temperature", "value_kind": "numeric"}])
        client.insert_timeseries("lab", "temperature", [(0, 21.0), (SECOND, 22.0)])
        assert built(client, DOUBLED) == [42.0, 44.0]
        assert factor_now(client) == 2
        unrelated_template = next(row for row in plan(client)["templates"] if row["id"] == "unrelated")

        select(v2)
        preview_conflicts(client, v1, v2)
        with pytest.raises(ReloadError) as refused:
            client.reload()
        assert refused.value.report["error"] == "declaration_conflict"
        client.insert_timeseries("lab", "temperature", [(2 * SECOND, 23.0)])
        assert built(client, DOUBLED) == [42.0, 44.0, 46.0]
        assert factor_now(client) == 2

        # Accept the new code without restarting.
        client.reload(allow_replacement=True)
        assert built(client, DOUBLED) == [63.0, 66.0, 69.0]
        assert factor_now(client) == 3
        assert next(row for row in plan(client)["templates"] if row["id"] == TRANSFORM)["annotations"][
            "location"] == "v2/cleaning.py:cleaner"
        assert client.reload()["conflicts"] == []

        # Switching back also requires approval.
        select(v1)
        with pytest.raises(ReloadError):
            client.reload()
        assert built(client, DOUBLED) == [63.0, 66.0, 69.0]
        client.reload(allow_replacement=True)
        assert built(client, DOUBLED) == [42.0, 44.0, 46.0]
        assert factor_now(client) == 2
        select(v2)
        client.reload(allow_replacement=True)
        assert built(client, DOUBLED) == [63.0, 66.0, 69.0]
        assert factor_now(client) == 3

        # The unrelated transform was never rebuilt and kept its outputs.
        assert built(client, plus_one) == [22.0, 23.0, 24.0]
        assert next(row for row in plan(client)["templates"] if row["id"] == "unrelated") == unrelated_template

    # A restart keeps the accepted location, and an ordinary reload agrees.
    with server(config) as client:
        assert next(row for row in plan(client)["templates"] if row["id"] == TRANSFORM)["annotations"][
            "location"] == "v2/cleaning.py:cleaner"
        assert client.reload()["conflicts"] == []
        assert built(client, DOUBLED) == [63.0, 66.0, 69.0]
        assert factor_now(client) == 3

        # The same code and helper moved to another same-named file: the
        # move is a replacement, and rebuilds nothing.
        select(declarations(tmp_path, "copy", 3))
        before = plan(client)
        client.reload(allow_replacement=True)
        after = plan(client)
        assert after["instances"] == before["instances"]
        assert [row["definition"] for row in after["templates"]] == [row["definition"] for row in before["templates"]]
        assert next(row for row in after["templates"] if row["id"] == TRANSFORM)["annotations"][
            "location"] == "copy/cleaning.py:cleaner"
        assert built(client, DOUBLED) == [63.0, 66.0, 69.0]

"""Declaration conflicts and invalid declarations on a real local server.

Two researchers share a server. Fletcher installed ``clean_temperature``
and the ``model_trainer`` actor; Mete's configuration declares the same
names from his own files. Each test writes the configuration a deployment
would, changes it, and reloads, checking what the server installs, what
it keeps running and what it reports through Python, the CLI and its log.
"""

import json
import re
from contextlib import closing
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
    """Counts its ticks; the count is its checkpointed state."""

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


def configure(directory, transforms=(), actors=()):
    """Write acquirium.toml listing these [[transforms]] and [[actors]] specs."""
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


def test_conflicting_reload_is_refused_until_acknowledged(tmp_path):
    fletcher = [write(tmp_path, "fletcher/fletcher_cleaning.py", CLEANING) + ":cleaner"]
    fletcher_actor = [write(tmp_path, "fletcher/fletcher_training.py", COUNTER + f'trainer = Counter(name="{ACTOR}")\n') + ":trainer"]
    mete = [write(tmp_path, "mete/mete_cleaning.py", CLEANING) + ":cleaner"]
    mete_actor = [write(tmp_path, "mete/mete_training.py", COUNTER + f'trainer = Counter(name="{ACTOR}")\n') + ":trainer"]
    config = configure(tmp_path, fletcher, fletcher_actor)
    client = aq.init(config, timeout=180)
    try:
        client.register_streams([{"source_id": "lab", "stream_name": "temperature", "value_kind": "numeric"}])
        client.insert_timeseries("lab", "temperature", [(0, 21.0), (SECOND, 22.0)])
        wait_for_count(client, ACTOR, 2)
        installed = plan(client)

        # Mete's configuration names the same transform and actor from his files.
        configure(tmp_path, mete, mete_actor)

        # A dry run lists both conflicts with both locations and changes nothing.
        preview = client.reload(dry_run=True)
        assert preview["conflicts"] == [
            {"kind": "actor", "name": ACTOR, "installed": "fletcher/fletcher_training.py:trainer",
             "proposed": "mete/mete_training.py:trainer"},
            {"kind": "transform", "name": TRANSFORM, "installed": "fletcher/fletcher_cleaning.py:cleaner",
             "proposed": "mete/mete_cleaning.py:cleaner"},
        ]
        assert plan(client) == installed

        # Installing refuses both before any change; Fletcher's actor keeps counting.
        before = len(counts(client, ACTOR))
        with pytest.raises(ReloadError) as refused:
            client.reload()
        report = refused.value.report
        assert (report["error"], report["stage"]) == ("declaration_conflict", "rejected")
        assert report["conflicts"] == preview["conflicts"]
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
        assert re.search(r"Transform\s+clean_temperature\s+Installed\s+fletcher/fletcher_cleaning.py:cleaner"
                         r"\s+Proposed\s+mete/mete_cleaning.py:cleaner", text.output)
        assert "acquirium reload --allow-replacement" in text.output
        document = CliRunner().invoke(cli.app, ["reload", "--json", *address])
        assert document.exit_code == 1
        assert json.loads(document.stdout)["conflicts"] == preview["conflicts"]

        # A failing install with the acknowledgment records no new location.
        configure(tmp_path, mete + [write(tmp_path, "mete/broken.py", "raise RuntimeError('typo')\n") + ":x"],
                  mete_actor)
        with pytest.raises(ReloadError) as broken:
            client.reload(allow_replacement=True)
        assert broken.value.report["declaration"]["location"] == "mete/broken.py:x"
        assert broken.value.report["declaration"]["line"] == 1
        configure(tmp_path, mete, mete_actor)
        assert client.reload(dry_run=True)["conflicts"] == preview["conflicts"]

        # Acknowledging replaces both. The move alone recomputes nothing: the
        # instance definitions are those already built, and the actor keeps
        # running from its committed count.
        accepted = client.reload(allow_replacement=True)
        assert accepted["conflicts"] == preview["conflicts"]
        assert accepted["actors"]["kept"] == [ACTOR]
        replaced = plan(client)
        assert replaced["instances"] == installed["instances"]
        assert ([row["definition"] for row in replaced["templates"]]
                == [row["definition"] for row in installed["templates"]])
        assert replaced["templates"][0]["annotations"]["location"] == "mete/mete_cleaning.py:cleaner"
        values = wait_for_count(client, ACTOR, len(counts(client, ACTOR)) + 1)
        assert values == list(range(1, len(values) + 1))

        # The acknowledgment applied once; Mete's locations are now the installed ones.
        assert client.reload()["conflicts"] == []
        # Fletcher reloading his own configuration is now the conflict.
        configure(tmp_path, fletcher, fletcher_actor)
        assert {item["proposed"] for item in client.reload(dry_run=True)["conflicts"]} == {
            fletcher[0], fletcher_actor[0]}

        # Two declarations of one name in a proposal are refused even with the acknowledgment.
        configure(tmp_path, mete + fletcher, mete_actor)
        with pytest.raises(ReloadError) as duplicate:
            client.reload(allow_replacement=True)
        assert duplicate.value.report["error"] == "duplicate_declaration"
        assert "fletcher/fletcher_cleaning.py:cleaner" in str(duplicate.value)
        assert plan(client) == replaced

        # Removing both forgets their locations, so anyone may reuse the names.
        configure(tmp_path)
        client.reload()
        configure(tmp_path, fletcher, fletcher_actor)
        result = client.reload()
        assert result["conflicts"] == [] and result["transforms"]["added"] == [TRANSFORM]
        assert result["actors"]["added"] == [ACTOR]

        # Equivalent spellings of one file are one location.
        absolute = str(tmp_path / "fletcher" / "fletcher_cleaning.py") + ":cleaner"
        configure(tmp_path, ["./fletcher//fletcher_cleaning.py:cleaner"], [absolute.replace("cleaning", "training").replace(":cleaner", ":trainer")])
        assert client.reload()["conflicts"] == []
    finally:
        aq.shutdown()


def checkpoints(directory):
    """The actors' committed checkpoint texts, read from the stopped server's store."""
    with closing(Core(directory / "data" / "escapement")) as core:
        snapshot = core.engine.snapshot()
        return {name: readings(snapshot, checkpoint_stream(name)) for name in (ACTOR, HEARTBEAT)}


def test_startup_conflict_keeps_transforms_and_stops_every_actor(tmp_path):
    # The same file name in another directory: a move a restart can load.
    trainer = COUNTER + f'trainer = Counter(name="{ACTOR}")\n'
    fletcher = [write(tmp_path, "fletcher/cleaning.py", CLEANING) + ":cleaner"]
    actors = [write(tmp_path, "fletcher/training.py", trainer) + ":trainer",
              write(tmp_path, "shared/heartbeat.py", COUNTER + f'beat = Counter(name="{HEARTBEAT}")\n') + ":beat"]
    mete = [write(tmp_path, "mete/cleaning.py", CLEANING) + ":cleaner"]
    mete_actors = [write(tmp_path, "mete/training.py", trainer) + ":trainer", actors[1]]
    config = configure(tmp_path, fletcher, actors)
    client = aq.init(config, timeout=180)
    try:
        client.register_streams([{"source_id": "lab", "stream_name": "temperature", "value_kind": "numeric"}])
        client.insert_timeseries("lab", "temperature", [(0, 21.0)])
        wait_for_count(client, ACTOR, 3)
        wait_for_count(client, HEARTBEAT, 3)
        installed = plan(client)
    finally:
        aq.shutdown()
    saved = checkpoints(tmp_path)
    assert all(saved.values())

    # Mete's configuration replaces the transform and the trainer. The
    # heartbeat's own entry is unchanged.
    configure(tmp_path, mete, mete_actors)
    client = aq.init(config, timeout=180)
    try:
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
        log =(tmp_path / "data" / ".runtime" / "server.log").read_text()
        assert "The server started without installing its configuration" in log
        assert "mete/cleaning.py:cleaner" in log and "Actors stopped" in log
    finally:
        aq.shutdown()
    # Nothing ran: both checkpoints, with their timer progress, are as they were.
    assert checkpoints(tmp_path) == saved

    # Restart again, then accept the replacement on reload: both actors
    # resume from their checkpoints, the trainer counting on from its state.
    client = aq.init(config, timeout=180)
    try:
        assert client.client.startup_status()["failure"]["conflicts"]
        last = json.loads(saved[ACTOR][0])["state"]
        result = client.reload(allow_replacement=True)
        assert result["actors"]["restarted"] == [HEARTBEAT, ACTOR]
        assert result["actors"]["kept"] == []
        assert client.client.startup_status()["resolved"]
        values = wait_for_count(client, ACTOR, last + 2)
        assert values == list(range(1, len(values) + 1))
        assert plan(client)["instances"] == installed["instances"]
    finally:
        aq.shutdown()

    # A second restart finds Mete's locations recorded and starts every actor.
    client = aq.init(config, timeout=180)
    try:
        status = client.client.startup_status()
        assert status["failure"] is None and status["error"] is None
        assert status["deployment"]["actors"] == {"running": [HEARTBEAT, ACTOR], "stopped": []}
    finally:
        aq.shutdown()


def test_invalid_declarations_report_the_first_entry_and_what_remains(tmp_path):
    good = [write(tmp_path, "good_cleaning.py", CLEANING) + ":cleaner"]
    config = configure(tmp_path, good)
    client = aq.init(config, timeout=180)
    try:
        installed = plan(client)
        # Two invalid entries: the first one listed is the one reported.
        first = write(tmp_path, "first_bad.py", "x = 1\n\ndef broken(:\n    pass\n") + ":x"
        second = write(tmp_path, "second_bad.py", "raise RuntimeError('second')\n") + ":x"
        configure(tmp_path, good + [first, second])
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
        configure(tmp_path, good + [ambiguous])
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
    finally:
        aq.shutdown()


# ── Same file names in different directories ────────────────────────────

SAME_NAME_CLEANING = f'''import acquirium as aq
from factors import FACTOR


class Scaled(aq.Transform):
    inputs = ("reading",)
    outputs = {{"doubled": aq.Output()}}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        return {{"doubled": inputs["reading"]["value"][0] * FACTOR}}


cleaner = Scaled(name="{TRANSFORM}", inputs={{"reading": aq.Stream.from_source("lab", "temperature")}})
'''

SAME_NAME_TRAINING = f'''import acquirium as aq
from factors import FACTOR


class Counter(aq.Actor):
    """Publishes its file's FACTOR on every tick."""

    outputs = {{"count": aq.Output()}}
    timers = {{"tick": "100ms"}}

    def initial_state(self):
        return 0

    def on_timer(self, tick):
        return aq.Transition(self.state + 1, {{"count": [(tick.scheduled_at, FACTOR)]}})


trainer = Counter(name="{ACTOR}")
'''

UNRELATED = '''import acquirium as aq


class PlusOne(aq.Transform):
    inputs = ("reading",)
    outputs = {"plus_one": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        return {"plus_one": inputs["reading"]["value"][0] + 1}


unrelated = PlusOne(name="unrelated", inputs={"reading": aq.Stream.from_source("lab", "temperature")})
'''


def owner(directory, folder, factor):
    """Write ``folder``'s cleaning.py and training.py, which import the
    ``factors.py`` beside them, and return their specs."""
    write(directory, f"{folder}/factors.py", f"FACTOR = {factor}\n")
    return ([write(directory, f"{folder}/cleaning.py", SAME_NAME_CLEANING) + ":cleaner"],
            [write(directory, f"{folder}/training.py", SAME_NAME_TRAINING) + ":trainer"])


def built(client, ref):
    """``ref``'s values once every accepted request has published and built."""
    client.wait({"sequence": client.engine_status()["accepted"]}, built=True, timeout=120)
    return client.client.timeseries_df(ref)["value"].to_list()


def factor_now(client):
    """The FACTOR of the actor that is running: the value it publishes next."""
    import time

    known = len(counts(client, ACTOR))
    deadline = time.monotonic() + 30
    while len(values := counts(client, ACTOR)) <= known:
        assert time.monotonic() < deadline, values
        time.sleep(0.05)
    return values[-1]


def test_same_named_files_in_other_directories_replace_on_a_running_server(tmp_path):
    """G1's example as written: ``fletcher/cleaning.py:cleaner`` replaced by
    ``mete/cleaning.py:cleaner``, each importing its own ``factors.py``,
    on a running server, in both directions and across a restart. An
    unrelated transform keeps working throughout."""
    plus_one = output_reference("unrelated", "unrelated", "plus_one")
    fletcher, fletcher_actor = owner(tmp_path, "fletcher", 2)
    mete, mete_actor = owner(tmp_path, "mete", 3)
    unrelated = [write(tmp_path, "shared/unrelated.py", UNRELATED) + ":unrelated"]
    config = configure(tmp_path, fletcher + unrelated, fletcher_actor)
    client = aq.init(config, timeout=180)
    try:
        client.register_streams([{"source_id": "lab", "stream_name": "temperature", "value_kind": "numeric"}])
        client.insert_timeseries("lab", "temperature", [(0, 21.0), (SECOND, 22.0)])
        assert built(client, DOUBLED) == [42.0, 44.0]
        assert factor_now(client) == 2
        unrelated_template = next(row for row in plan(client)["templates"] if row["id"] == "unrelated")

        # Mete's files have the same names. A dry run names both locations.
        configure(tmp_path, mete + unrelated, mete_actor)
        installed = plan(client)
        preview = client.reload(dry_run=True)
        assert preview["conflicts"] == [
            {"kind": "actor", "name": ACTOR, "installed": "fletcher/training.py:trainer",
             "proposed": "mete/training.py:trainer"},
            {"kind": "transform", "name": TRANSFORM, "installed": "fletcher/cleaning.py:cleaner",
             "proposed": "mete/cleaning.py:cleaner"},
        ]
        assert plan(client) == installed

        # A normal reload refuses; Fletcher's calculation and actor keep running.
        with pytest.raises(ReloadError) as refused:
            client.reload()
        assert refused.value.report["error"] == "declaration_conflict"
        client.insert_timeseries("lab", "temperature", [(2 * SECOND, 23.0)])
        assert built(client, DOUBLED) == [42.0, 44.0, 46.0]
        assert factor_now(client) == 2

        # Accepted without a restart: Mete's code, with Mete's helper, runs.
        client.reload(allow_replacement=True)
        assert built(client, DOUBLED) == [63.0, 66.0, 69.0]
        assert factor_now(client) == 3
        assert next(row for row in plan(client)["templates"] if row["id"] == TRANSFORM)["annotations"][
            "location"] == "mete/cleaning.py:cleaner"
        assert client.reload()["conflicts"] == []

        # And back, and forth again.
        configure(tmp_path, fletcher + unrelated, fletcher_actor)
        with pytest.raises(ReloadError):
            client.reload()
        assert built(client, DOUBLED) == [63.0, 66.0, 69.0]
        client.reload(allow_replacement=True)
        assert built(client, DOUBLED) == [42.0, 44.0, 46.0]
        assert factor_now(client) == 2
        configure(tmp_path, mete + unrelated, mete_actor)
        client.reload(allow_replacement=True)
        assert built(client, DOUBLED) == [63.0, 66.0, 69.0]
        assert factor_now(client) == 3

        # The unrelated transform was never rebuilt and kept its outputs.
        assert built(client, plus_one) == [22.0, 23.0, 24.0]
        assert next(row for row in plan(client)["templates"] if row["id"] == "unrelated") == unrelated_template
    finally:
        aq.shutdown()

    # A restart keeps the accepted location, and an ordinary reload agrees.
    client = aq.init(config, timeout=180)
    try:
        assert next(row for row in plan(client)["templates"] if row["id"] == TRANSFORM)["annotations"][
            "location"] == "mete/cleaning.py:cleaner"
        assert client.reload()["conflicts"] == []
        assert built(client, DOUBLED) == [63.0, 66.0, 69.0]
        assert factor_now(client) == 3

        # The same code and helper moved to another same-named file: the
        # move is a replacement, and rebuilds nothing.
        team, team_actor = owner(tmp_path, "team", 3)
        configure(tmp_path, team + unrelated, team_actor)
        before = plan(client)
        client.reload(allow_replacement=True)
        after = plan(client)
        assert after["instances"] == before["instances"]
        assert [row["definition"] for row in after["templates"]] == [row["definition"] for row in before["templates"]]
        assert next(row for row in after["templates"] if row["id"] == TRANSFORM)["annotations"][
            "location"] == "team/cleaning.py:cleaner"
        assert built(client, DOUBLED) == [63.0, 66.0, 69.0]
    finally:
        aq.shutdown()

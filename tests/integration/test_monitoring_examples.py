"""Exercise the public walkthroughs with their own drivers and private local stores."""
import json
from pathlib import Path
import runpy
import shutil
import sys
from time import monotonic, sleep

import pytest

import acquirium as aq
from acquirium.cli import app
from typer.testing import CliRunner

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("separate_server")]
EXAMPLES = Path(__file__).resolve().parents[2] / "examples"


def prepare(tmp_path, monkeypatch, name):
    """Make config edits beside the example's modules without touching checkout data."""
    folder = shutil.copytree(EXAMPLES / name, tmp_path / name,
                             ignore=shutil.ignore_patterns(".acquirium", ".venv", "__pycache__"))
    monkeypatch.chdir(folder)
    config = folder / "acquirium.toml"
    config.write_text(config.read_text().replace("[server]", "[server]\nport = 0"))
    return config


def observe(read, ready, timeout=90):
    """Wait for a published reading or checkpoint, showing the last result on timeout."""
    deadline = monotonic() + timeout
    while True:
        value = read()
        if ready(value):
            return value
        if monotonic() >= deadline:
            raise AssertionError(f"Still waiting for {read}: {value}")
        sleep(.25)


def test_actor_predictions_resume_from_the_saved_fit(tmp_path, monkeypatch):
    config = prepare(tmp_path, monkeypatch, "actors")

    def fits():
        saved = client.client.actor_checkpoint("membrane-fit")
        return json.loads(saved)["state"]["fits"] if saved else 0

    try:
        client = aq.init(config, timeout=180)
        alarm = client.stream("actor:turbidity-alarm", "alarm")
        permeability = client.stream("actor:membrane-fit", "permeability")
        prediction = client.query().measurement(transform="predict-membrane-flux")
        # The driver holds pressure at 3 and doubles permeability after 20 seconds.
        events = observe(alarm.dataframe, lambda frame: frame.height > 0)
        assert events["value"].to_list() == [1.] * events.height
        observe(permeability.dataframe, lambda frame: frame.height and frame["value"][-1] == 4.)
        observe(prediction.dataframe, lambda frame: frame.height and frame.to_series(-1)[-1] == 12.)
        for args, expected in [(["list"], "membrane-fit"), (["logs", "turbidity-alarm"], "started pid")]:
            result = CliRunner().invoke(app, ["actor", *args, "--server-url", client.address])
            assert result.exit_code == 0 and expected in result.output, result.output

        saved = fits()
        assert saved > 0
        aq.shutdown()
        client = aq.init(config, timeout=180)
        assert fits() >= saved
        observe(fits, lambda count: count > saved)
        assert client.status().exit_code(check=True) == 0
    finally:
        aq.shutdown()


def test_level_walkthrough_installs_cleaner_alarm_and_forecast(tmp_path, monkeypatch):
    config = prepare(tmp_path, monkeypatch, "beta_walkthrough")

    def add(section, spec):
        with config.open("a") as file:
            file.write(f'\n[[{section}]]\nspec = "{spec}"\n')
        result = plant.reload()
        assert result.installed and not result.failed_actors, result
        assert result.wait(timeout=90)["state"] == "caught_up"

    try:
        monkeypatch.setattr(sys, "argv", ["show_level.py"])
        session = runpy.run_path("show_level.py")
        plant = session["plant"]
        level = plant.stream("demo-tank", "level")
        observe(lambda: level.dataframe(view="raw"), lambda frame: frame.height >= 7)
        add("transforms", "clean_level.py:clean_level")
        add("transforms", "level_alarm.py:high_level")
        alarm = plant.query().measurement(transform="high-level", port="high")
        observe(alarm.dataframe, lambda frame: set(frame.to_series(-1)) == {0., 1.})
        session["show_level"]()
        assert level.dataframe(view="raw")["value"].max() > 14
        assert level.dataframe()["value"].max() <= 14

        add("actors", "forecast_level.py:forecast_level")
        forecast = plant.stream("actor:forecast-level", "forecast")
        frame = observe(forecast.dataframe, lambda frame: frame.height >= 3)
        assert frame.tail(3)["time"].diff().dt.total_seconds().to_list() == [None, 4, 4]
        assert plant.status().exit_code(check=True) == 0

        # The optional filter replaces the cleaner and keeps the alarm and actor.
        config.write_text(config.read_text().replace(
            "clean_level.py:clean_level", "hourly_outliers.py:hourly_outliers"))
        preview = plant.reload(dry_run=True)
        assert preview["transforms"]["removed"] == ["clean-level"]
        change = plant.reload()
        assert change.installed and not change.failed_actors
        assert change.wait(timeout=90)["state"] == "caught_up"
        assert plant.list_transforms()["hourly-outliers"].summary["status"] == "active"
    finally:
        aq.shutdown()

"""Fit membrane permeability in an actor and apply it in a separate app."""

import pandas as pd
import polars as pl

import acquirium as aq


class MembraneFit:
    def initial_state(self):
        # Count successful fits to show how the actor carries state across ticks.
        return {"fits": 0}

    def on_timer(self, tick: aq.TimerFired) -> aq.Transition:
        # Both inputs come from the same published snapshot and training interval.
        end = pd.Timestamp(tick.scheduled_at)
        start = end - tick.interval
        pressure = tick.snapshot.read("pressure", start=start, end=end)
        flux = tick.snapshot.read("flux", start=start, end=end)
        pairs = pressure.select("time", pl.col("value").alias("pressure")).join(
            flux.select("time", pl.col("value").alias("flux")), on="time"
        ).drop_nulls()
        if pairs.is_empty():
            return aq.Transition(self.state)

        # Least squares for flux = permeability × pressure, with zero intercept.
        pressure_values = pairs["pressure"]
        pressure_squared = pressure_values.dot(pressure_values)
        if pressure_squared == 0:
            return aq.Transition(self.state)
        permeability = pressure_values.dot(pairs["flux"]) / pressure_squared
        # The timestamp decides which readings are run against this model.
        # Stamp it when the fit finishes so it applies to later readings, or use
        # tick.scheduled_at to also recalculate readings that arrived during the fit.
        effective_at = pd.Timestamp.now(tz="UTC")
        return aq.Transition(
            {"fits": self.state["fits"] + 1},
            {"permeability": [(effective_at, permeability)]},
        )


fit = aq.Actor(
    name="membrane-fit",
    handler=MembraneFit,
    inputs={
        "pressure": aq.Stream.from_source("membrane", "pressure"),
        "flux": aq.Stream.from_source("membrane", "flux"),
    },
    outputs={"permeability": "numeric"},
    timers={"train": pd.Timedelta("4s")},
)


def predict(frame, context):
    """Flux from the latest pressure and the latest fitted permeability in the window."""
    latest = frame.drop_nulls("value").sort("time").group_by("input").last()
    values = dict(zip(latest["input"], latest["value"]))
    if "pressure" not in values or "permeability" not in values:
        return {"flux": None}
    return {"flux": values["pressure"] * values["permeability"]}


def prediction(client, parameters):
    pressure = str(client.stream("membrane", "pressure"))
    permeability = str(client.stream("actor:membrane-fit", "permeability"))
    return aq.App(
        name="predict-membrane-flux",
        group=aq.ALL,
        inputs={
            "pressure": client.query().measurement(alias="pressure", stream=pressure),
            "permeability": client.query().measurement(alias="permeability", stream=permeability),
        },
        outputs={"flux": aq.Output()},
        function=predict,
        # Each second, predict from the readings of the minute before it; a
        # coefficient more than a minute old is no longer applied.
        window=aq.Rolling(lookback="1m", step="1s"),
    )

"""Fit a short trend on a timer and publish the next three predictions."""

from datetime import timedelta

import numpy as np

import acquirium as aq


class ForecastLevel(aq.Actor):
    inputs = ("level",)
    outputs = {"forecast": aq.Output(unit="http://qudt.org/vocab/unit/M")}
    timers = {"train": "12s"}

    def initial_state(self):
        """Count the fits that successfully publish a forecast."""
        return {"fits": 0}

    def on_timer(self, tick: aq.TimerFired) -> aq.Transition:
        """Fit level against time in the last 24 seconds of the snapshot."""
        # Anchor the training window to the timer event.
        end = tick.scheduled_at
        readings = tick.snapshot.read(
            "level", start=end - timedelta(seconds=24), end=end
        ).drop_nulls("value")
        # Keep the current state while the first few buckets arrive.
        if readings.height < 3:
            return aq.Transition(self.state)

        # Set time zero at the tick, so the intercept is the fitted level now.
        seconds = [(sample_time - end).total_seconds() for sample_time in readings["time"]]
        slope, level_now = np.polyfit(seconds, readings["value"].to_numpy(), 1)

        # Forecast three future timestamps at the cleaner’s four-second cadence.
        predictions = []
        for seconds_ahead in (4, 8, 12):
            when = end + timedelta(seconds=seconds_ahead)
            level = float(level_now + slope * seconds_ahead)
            predictions.append((when, level))

        # Return the state to save and the readings to publish on this tick.
        return aq.Transition(
            state={"fits": self.state["fits"] + 1},
            writes={"forecast": predictions},
        )


forecast_level = ForecastLevel(
    name="forecast-level",
    inputs={"level": aq.Stream.from_source("demo-tank", "level")},
)

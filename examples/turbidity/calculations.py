"""Turbidity cleaning and the sustained-turbidity alarm for the turbidity tutorial.

The two classes are the calculations; ``apps`` binds them to the plant
model's turbidity measurements. ``acquirium.toml`` in this folder installs
what ``apps`` returns.
"""

from datetime import timedelta

import polars as pl

import acquirium as aq

TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"


class TurbidityClean(aq.Canonical):
    """One clean turbidity value per minute, from the raw readings around it."""

    # Clean each minute using readings on either side.
    window = aq.Rolling(lookback="5m", step="1m", lookahead="5m")

    def calculate(self, readings, context):
        # Fault codes arrive as text, with no numeric value.
        readings = readings.filter(pl.col("value").is_not_null()).sort("time")
        # A spike, such as a bubble past the sensor, sits far from the median.
        threshold = context["parameters"]["threshold"]
        median = readings["value"].median()
        readings = readings.filter((pl.col("value") - median).abs() <= threshold)
        if readings.is_empty():
            return readings.select("time", "value")

        # Average the remaining readings within each minute.
        minutes = readings.group_by_dynamic("time", every="1m").agg(pl.col("value").mean())
        # Fill gaps between valid minutes; the series starts and ends at real minutes.
        grid = pl.datetime_range(minutes["time"].min(), minutes["time"].max(), "1m", eager=True)
        grid = grid.cast(minutes["time"].dtype).alias("time").to_frame()
        filled = grid.join(minutes, on="time", how="left").with_columns(pl.col("value").interpolate())
        # The canonical keeps the minute at each window's output time.
        return filled


class TurbidityAlarm(aq.App):
    """1 when clean turbidity stayed above the limit for the whole duration."""

    inputs = ("turbidity",)
    outputs = {"alarm": aq.Output()}
    # Read enough history for the longest configured duration.
    window = aq.Rolling(lookback="15m", step="1m")

    def calculate(self, inputs, context):
        frame = inputs["turbidity"]
        t = context["output_time"]
        # Report only at minutes that have a clean value.
        if frame.filter(pl.col("time") == t).is_empty():
            return {"alarm": None}

        limit = context["parameters"]["limit_ntu"]
        minutes = context["parameters"]["sustained_minutes"]
        recent = frame.filter(pl.col("time") > t - timedelta(minutes=minutes))
        sustained = recent.height == minutes and recent["value"].min() > limit
        return {"alarm": 1 if sustained else 0}


def apps(client, parameters):
    """The cleaner, one instance per analyser, and the alarm, one per location."""
    # Start cleaner
    # Find the turbidity measurements and their plant locations.
    turbidity = (
        client.query()
        .measurement(alias="turbidity", quantity_kind=TURBIDITY)
        .context(alias="location")
    )
    # The cleaned series becomes the canonical version of each analyser's measurement.
    cleaner = TurbidityClean(
        name="turbidity-clean",
        measurement=turbidity,
        # The largest acceptable deviation from the local median, tighter
        # for the combined outlet. Each analyser's point is its scope.
        parameters={"threshold": 1.0},
        scope_parameters={"urn:turbidity:combined-turbidity": {"threshold": 0.5}},
    )
    # End cleaner

    # Start alarm
    # The same query reads the cleaned values, one instance per location.
    alarm = TurbidityAlarm(
        name="turbidity-alarm",
        for_each=turbidity,
        inputs={"turbidity": turbidity},
        parameters={"limit_ntu": 0.5, "sustained_minutes": 15},
        # The combined outlet uses a lower limit and shorter duration.
        scope_parameters={"urn:turbidity:combined": {"limit_ntu": 0.3, "sustained_minutes": 5}},
    )
    # End alarm
    return [cleaner, alarm]

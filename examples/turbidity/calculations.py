"""Turbidity cleaning and alarm calculations for the turbidity tutorial."""

from datetime import timedelta

import polars as pl


def clean(frame, context):
    """One clean turbidity value per minute, from the raw readings around it."""
    # Fault codes arrive as text, with no numeric value.
    readings = frame.filter(pl.col("value").is_not_null()).sort("time")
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


def alarm(frame, context):
    """1 when clean turbidity stayed above the limit for the whole duration."""
    t = context["output_time"]
    # Report only at minutes that have a clean value.
    if frame.filter(pl.col("time") == t).is_empty():
        return {"alarm": None}

    limit = context["parameters"]["limit_ntu"]
    minutes = context["parameters"]["sustained_minutes"]
    recent = frame.filter(pl.col("time") > t - timedelta(minutes=minutes))
    sustained = recent.height == minutes and recent["value"].min() > limit
    return {"alarm": 1 if sustained else 0}

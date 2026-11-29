"""Pure calculations; each app's identity is this whole file."""

from datetime import timedelta

import polars as pl


def tank_mean(frame, context):
    """Sample-weighted mean of all selected observations in one UTC bucket."""
    return {"mean": frame["value"].mean()}


def hottest_tank(frame, context):
    """Maximum of tank means at the same bucket timestamp."""
    return {"hottest": frame["value"].max()}


def high_temperature(frame, context):
    """Emit the hottest temperature above the plant's threshold parameter; otherwise clear."""
    values = frame["value"].drop_nulls()
    if len(values) > 1:
        raise ValueError("alarm expects one hottest-tank value per timestamp")
    value = values.first()
    return {"alarm": value if value is not None and value > context["parameters"]["threshold"] else None}


def daily_volume(frame, context, previous):
    """Integrate hourly flow rates, carrying the previous rate and the day's volume."""
    rates = frame.filter(pl.col("value").is_not_null())["value"]
    if rates.is_empty():
        return {"rate": None, "volume": None}
    rate = rates.item()
    earlier_rate = previous.value("rate")
    volume = 0.0
    if earlier_rate is not None:
        elapsed = context["output_time"] - previous.output_time
        if previous.output_time.date() == context["output_time"].date():
            volume = previous.value("volume", 0.0)
        volume += (earlier_rate + rate) / 2 * (elapsed / timedelta(hours=1))
    return {"rate": rate, "volume": volume}

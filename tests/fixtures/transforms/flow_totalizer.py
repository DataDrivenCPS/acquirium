"""A sequential transform: integrate hourly flow rates into each day's volume.

Each call reads the previous window's results, so the volume carries from
hour to hour and restarts at midnight UTC. A late reading repairs every
later volume of that day.
"""

from datetime import timedelta

import polars as pl

import acquirium as aq


class DailyVolume(aq.Transform):
    inputs = ("flow",)
    outputs = {"volume": aq.Output(), "rate": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context, previous):
        rates = inputs["flow"].filter(pl.col("value").is_not_null())["value"]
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

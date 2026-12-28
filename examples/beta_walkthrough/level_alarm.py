"""Raise an alarm when the cleaned level exceeds 10.5 metres."""

import acquirium as aq


class HighLevelAlarm(aq.Transform):
    inputs = ("level",)
    outputs = {"high": aq.Output()}
    # Evaluate at each timestamp of the cleaned series.
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        """Write one alarm value for each available cleaned reading."""
        clean = inputs["level"]
        # A bucket with no cleaned reading has no alarm value.
        if clean.is_empty():
            return {"high": None}

        level = clean["value"].item()
        return {"high": int(level > 10.5)}


# The usual measurement query follows the canonical replacement.
level = aq.Stream.from_source("demo-tank", "level")
tank_level = aq.Query().measurement(stream=level)
high_level = HighLevelAlarm(
    name="high-level",
    inputs={"level": tank_level},
)

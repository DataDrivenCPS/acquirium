"""Make the cleaned values the default view of the tank measurement."""

import polars as pl

import acquirium as aq


class CleanLevel(aq.CanonicalTransform):
    # Acquirium groups the raw readings into one window every four seconds.
    window = aq.FixedBucket("4s")

    def calculate(self, readings, context):
        """Discard impossible levels and average the remaining samples."""
        valid = readings.filter(pl.col("value") <= 14.0)
        average = valid["value"].mean()

        # The canonical transform keeps the value at this bucket's output time.
        return pl.DataFrame({
            "time": [context["output_time"]],
            "value": [average],
        })


# Select the driver's stream by its source and name.
level = aq.Stream.from_source("demo-tank", "level")
clean_level = CleanLevel(
    name="clean-level",
    measurement=aq.Query().measurement(stream=level),
)

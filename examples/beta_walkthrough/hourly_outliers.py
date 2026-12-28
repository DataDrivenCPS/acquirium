"""Drop numeric outliers from each stream's UTC clock-hour buckets."""

import polars as pl

import acquirium as aq


class HourlyOutliers(aq.CanonicalTransform):
    window = aq.FixedBucket("1h")

    def calculate(self, readings, context):
        """Keep readings within two population standard deviations of the mean."""
        values = readings["value"]
        mean = values.mean()
        sigma = values.std(ddof=0)

        # Text readings and analyser fault codes pass through.
        if mean is None:
            return readings.select("time", "value", "text")

        distance = (pl.col("value") - mean).abs()
        keep = pl.col("value").is_null() | (distance <= 2 * sigma)
        return readings.filter(keep).select("time", "value", "text")


hourly_outliers = HourlyOutliers(
    name="hourly-outliers",
    measurement=aq.Query().measurement(),
)

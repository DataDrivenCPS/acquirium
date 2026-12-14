"""Clean each measurement independently in UTC hours, including during backfill."""

import polars as pl

import acquirium as aq


class HourlyOutliers(aq.CanonicalTransform):
    """Keep text and readings within two population standard deviations."""

    window = aq.FixedBucket("1h")

    def calculate(self, readings, context):
        """Reference calculation for a single measurement hour."""
        values = readings["value"]
        mean = values.mean()
        if mean is None:
            return readings.select("time", "value", "text")
        distance = (pl.col("value") - mean).abs()
        keep = pl.col("value").is_null() | (distance <= 2 * values.std(ddof=0))
        return readings.filter(keep).select("time", "value", "text")

    def calculate_batch(self, readings, windows, parameters):
        """Share one filter across hours while retaining scalar reduction order."""
        if not readings["window"].is_sorted():
            return NotImplemented
        sizes = readings.group_by("window", maintain_order=True).len()
        values = readings["value"]
        stats = []
        offset = 0
        for length in sizes["len"]:
            # Grouped reductions can round differently even for a constant
            # signal. With zero variance one ulp can reject a whole hour.
            part = values.slice(offset, length)
            stats.append((part.mean(), part.std(ddof=0)))
            offset += length
        bounds = pl.DataFrame(stats, schema={"mean": pl.Float64, "sigma": pl.Float64}, orient="row")
        limits = sizes.select("window").hstack(bounds)
        joined = readings.join(limits, on="window", maintain_order="left")
        value = pl.col("value")
        keep = value.is_null() | ((value - pl.col("mean")).abs() <= 2 * pl.col("sigma"))
        return joined.filter(keep).select("window", "time", "value", "text")


hourly_outliers = HourlyOutliers(name="hourly-outliers", measurement=aq.Query().measurement())

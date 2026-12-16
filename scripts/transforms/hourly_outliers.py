"""Clean each measurement independently in UTC hours, including during backfill."""

import polars as pl

import acquirium as aq


def _hourly_stats(values):
    """Return the mean and population deviation of one contiguous hour."""
    # Polars ignores nulls (text readings) in these reductions. Identical
    # numbers can yield both a rounded mean and a tiny positive deviation.
    # Compare extrema exactly so small real changes still reach the filter.
    minimum = values.min()
    if minimum is None or minimum == values.max():
        return minimum, 0.0
    return values.mean(), values.std(ddof=0)


class HourlyOutliers(aq.CanonicalTransform):
    """Keep text and readings within two population standard deviations."""

    window = aq.FixedBucket("1h")

    def calculate(self, readings, context):
        """Reference calculation for a single measurement hour."""
        # Polars can split the same hour into different chunks after a
        # parallel filter. Use the same reduction order as the batch slices.
        mean, sigma = _hourly_stats(readings["value"].rechunk())
        if sigma == 0:
            return readings.select("time", "value", "text")
        distance = (pl.col("value") - mean).abs()
        keep = pl.col("value").is_null() | (distance <= 2 * sigma)
        return readings.filter(keep).select("time", "value", "text")

    def calculate_batch(self, readings, windows, parameters):
        """Share one filter across hours while retaining scalar reduction order."""
        if not readings["window"].is_sorted():
            return NotImplemented
        sizes = readings.group_by("window", maintain_order=True).len()
        values = readings["value"].rechunk()
        stats = []
        offset = 0
        for length in sizes["len"]:
            stats.append(_hourly_stats(values.slice(offset, length)))
            offset += length
        bounds = pl.DataFrame(stats, schema={"mean": pl.Float64, "sigma": pl.Float64}, orient="row")
        limits = sizes.select("window").hstack(bounds)
        joined = readings.join(limits, on="window", maintain_order="left")
        value = pl.col("value")
        sigma = pl.col("sigma")
        keep = value.is_null() | (sigma == 0) | ((value - pl.col("mean")).abs() <= 2 * sigma)
        return joined.filter(keep).select("window", "time", "value", "text")


hourly_outliers = HourlyOutliers(name="hourly-outliers", measurement=aq.Query().measurement())

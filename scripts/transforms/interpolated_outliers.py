"""Replace isolated numeric outliers inside six-hour UTC measurement buckets."""

import polars as pl

import acquirium as aq


class InterpolatedOutliers(aq.CanonicalTransform):
    """Interpolate between good numeric neighbors, dropping unbracketed outliers."""

    window = aq.FixedBucket("6h")

    def calculate(self, readings, context):
        """Reference calculation for a single stream and bucket."""
        numbers = readings.filter(pl.col("value").is_not_null()).sort("time")
        original = readings.select("time", "value", "text")
        if numbers.height < 3:
            return original
        values = numbers["value"]
        median = values.median()
        spread = max(1.4826 * (values - median).abs().median(), 1e-3 * abs(median))
        if spread == 0:
            return original
        outlier = (pl.col("value") - median).abs() > context["parameters"]["threshold"] * spread
        cleaned = (
            numbers.with_columns(pl.when(outlier).then(None).otherwise(pl.col("value")).alias("value"))
            .with_columns(pl.col("value").interpolate_by("time"))
            .filter(pl.col("value").is_not_null())
            .select("time", "value", "text")
        )
        return pl.concat([cleaned, original.filter(pl.col("value").is_null())]).sort("time")

    def calculate_batch(self, readings, windows, parameters):
        """Apply each scope's threshold and interpolate only within its own window."""
        columns = ["window", "time", "value", "text"]
        value = pl.col("value")
        # A fault code must neither influence the median nor become a gap
        # for interpolation. Put it back at its original timestamp below.
        text = readings.filter(value.is_null()).select(columns)
        numbers = readings.filter(value.is_not_null()).sort("window", "time")
        if numbers.is_empty():
            return text
        limits = windows.select("window").with_columns(pl.Series(
            "threshold", [parameters[scope]["threshold"] for scope in windows["scope"]],
            dtype=pl.Float64,
        ))
        numbers = numbers.join(limits, on="window", maintain_order="left").with_columns(
            value.median().over("window").alias("median"),
            pl.len().over("window").alias("count"),
        )
        distance = (value - pl.col("median")).abs()
        spread = pl.max_horizontal(
            1.4826 * distance.median().over("window"), 1e-3 * pl.col("median").abs(),
        )
        outlier = ((pl.col("count") >= 3) & (spread > 0)
                   & (distance > pl.col("threshold") * spread))
        cleaned = (
            numbers.with_columns(pl.when(outlier).then(None).otherwise(value).alias("value"))
            .with_columns(value.interpolate_by("time").over("window"))
            .filter(value.is_not_null())
            .select(columns)
        )
        return pl.concat([cleaned, text]).sort("window", "time")


interpolated_outliers = InterpolatedOutliers(
    name="interpolated-outliers", measurement=aq.Query().measurement(), parameters={"threshold": 3.5},
)

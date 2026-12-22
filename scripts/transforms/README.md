# Temperature normalization

`temperature_normalization.py:temperature_normalization` is an
`aq.CanonicalTransform`. Every temperature measurement then reads in degrees
Celsius: its `unit=` converts each stream before its function runs, and
readers and transforms that query the measurement see the converted values.
`view("raw")` still reads the originals.

Install it by listing it in `acquirium.toml`, then start the server or run
`acquirium reload`:

```toml
[[transforms]]
spec = "scripts/transforms/temperature_normalization.py:temperature_normalization"
```

For a rolling gap-fill calculation, see the
[turbidity tutorial](../../docs/tutorials/turbidity.md).

## Batch independent fixed buckets

[HourlyOutliers](hourly_outliers.py) treats each measurement and UTC hour
separately. It keeps text and all identical numeric readings in a constant
hour. When the numeric minimum and maximum differ, it drops readings
farther than two population standard deviations from the mean. Its example
query selects **all measurements**. Narrow it before installing if only
some signals should be cleaned.

```toml
[[transforms]]
spec = "scripts/transforms/hourly_outliers.py:hourly_outliers"
```

For a six-hour alternative, [InterpolatedOutliers](interpolated_outliers.py)
flags deviations from the median using a scaled median absolute deviation
with a floor of 0.1% of the absolute median. The default threshold is 3.5.
It interpolates by timestamp between good numeric neighbors in the same
bucket and drops unbracketed outliers. Text readings pass through unchanged.
Choose one cleaner for each measurement. Both examples select all measurements.

```toml
[[transforms]]
spec = "scripts/transforms/interpolated_outliers.py:interpolated_outliers"
```

Keep `calculate` as the reference implementation. To process many independent
buckets in one worker call, define a second method on the concrete class.

- On `aq.CanonicalTransform`, use
  `calculate_batch(self, readings, windows, parameters)` and return one
  Polars DataFrame.
- On `aq.Transform`, use `calculate_batch(self, inputs, windows, parameters)`.
  Both inputs and results are dictionaries of frames keyed by input label
  or output port. Return every declared port, including empty frames.

The input frames have their usual columns plus the integer `window` key.
The `windows` frame maps it to `scope`, `output_time`, `window_start` and
`window_end`. Use `parameters.get(scope, {})` for that scope's merged
parameters. A call may contain several measurements for the same hour.
Group by `window` to keep them apart. Keys are local to one call.

Return explicit `window` and timezone-aware `time` columns and at least one
of `value` and `text`. An omitted window contributes no output rows. A
correction can therefore remove the previous output for that window.
Escapement checks timestamps against the half-open bucket bounds and rejects
duplicates. Return `NotImplemented` to decline a batch. The worker retries
ordinary calls on a decline, an exception or an invalid batch result.
Keep both methods free of side effects.

Only independent `FixedBucket` transforms use this path. Sequential,
pointwise and rolling calculations, classes that inherit a batch method
without defining their own, and collections with a query alias called
`window` use the original interface. Captured helpers work in both methods.
Install the updated adapter on the workers and reload the transform.
The adapter is part of the recorded runtime identity. Reloading can
trigger historical recomputation.

The hourly example keeps the scalar Series reductions on slices in input order,
then filters the whole batch at once. A grouped reduction can round a
constant signal differently and change which rows pass the threshold.
Compare both methods on your own data before deploying a new calculation.

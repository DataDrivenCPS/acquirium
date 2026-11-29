"""Sequential calculations, and a residual over a rolling window.

The first three take ``previous``, so their windows run in event-time order
and each call sees the latest earlier window's results. Those results are
the function's state: whatever a function carries forward, it returns.
"""

import math

import polars as pl


def smoothed(frame, context, previous):
    """Exponentially weighted mean with time constant ``tau_seconds``, weighted by
    the time since the previous reading."""
    values = frame["value"].drop_nulls()
    if values.is_empty():
        return {"smoothed": None}
    value = values.mean()
    if previous.output_time is not None:
        elapsed = context["output_time"] - previous.output_time
        weight = math.exp(-elapsed.total_seconds() / context["parameters"]["tau_seconds"])
        value = weight * previous.value("smoothed") + (1 - weight) * value
    return {"smoothed": value}


def drift(frame, context, previous):
    """Upper CUSUM of conductivity above ``target`` plus ``slack``, and an
    alarm carrying the statistic while it exceeds ``limit``.

    The statistic returns to zero in normal operation, and a repair stops at
    the first window where it does."""
    values = frame["value"].drop_nulls()
    if values.is_empty():
        return {"cusum": None, "alarm": None}
    parameters = context["parameters"]
    excess = values.mean() - parameters["target"] - parameters["slack"]
    statistic = max(0.0, previous.value("cusum", 0.0) + excess)
    alarm = statistic if statistic > parameters["limit"] else None
    return {"cusum": statistic, "alarm": alarm}


def permeability(frame, context, previous):
    """Recursive least-squares estimate of permeability in flux = A x TMP,
    from each window's mean flux and TMP. ``forgetting`` below 1 discounts
    older windows so the estimate follows fouling; the estimate's variance
    is state too, so it is returned beside it."""
    flux = frame.filter(pl.col("input") == "flux")["value"].drop_nulls()
    tmp = frame.filter(pl.col("input") == "tmp")["value"].drop_nulls()
    if flux.is_empty() or tmp.is_empty() or tmp.mean() <= 0:
        return {"permeability": None, "variance": None}
    parameters = context["parameters"]
    forgetting = parameters["forgetting"]
    estimate = previous.value("permeability", parameters["initial"])
    variance = previous.value("variance", parameters["initial_variance"])
    x, y = tmp.mean(), flux.mean()
    gain = variance * x / (forgetting + x * variance * x)
    estimate += gain * (y - x * estimate)
    variance = (1 - gain * x) * variance / forgetting
    return {"permeability": estimate, "variance": variance}


def residual(frame, context):
    """Expected flux at the output time from the latest permeability estimate
    in the window, and the measured flux's departure from it."""
    now = frame.filter(pl.col("time") == context["output_time"])
    flux = now.filter(pl.col("input") == "flux")["value"].drop_nulls()
    tmp = now.filter(pl.col("input") == "tmp")["value"].drop_nulls()
    estimate = frame.filter(pl.col("input") == "permeability").sort("time")["value"].drop_nulls()
    if flux.is_empty() or tmp.is_empty() or estimate.is_empty():
        return {"expected": None, "residual": None}
    expected = estimate[-1] * tmp.mean()
    return {"expected": expected, "residual": flux.mean() - expected}

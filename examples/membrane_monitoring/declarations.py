"""Membrane-skid apps whose results build on the results before them.

The first three take ``previous``, so their windows run in event-time order
and each call sees the latest earlier window's results. Those results are
the calculation's state: whatever it carries forward, it returns.
``acquirium.toml`` installs the four apps that ``apps`` returns.
"""

import math
from pathlib import Path

import polars as pl

import acquirium as aq

DIRECTORY = Path(__file__).resolve().parent
SOURCE = "membrane-skids"
SMOOTHED = "permeate-conductivity-smoothed"
DRIFT = "permeate-conductivity-drift"
PERMEABILITY = "membrane-permeability"
RESIDUAL = "permeate-flux-residual"
SKIDS = ("urn:membrane:skid-1", "urn:membrane:skid-2")
MINUTE = 60_000_000_000
HOUR = 60 * MINUTE
CONDUCTIVITY_UNIT = "http://qudt.org/vocab/unit/MicroS-PER-CentiM"
PRESSURE_UNIT = "http://qudt.org/vocab/unit/BAR"
# The smoothing time constant; the drift detector's normal level, allowance
# and alarm limit (uS/cm) for each skid; and the permeability fit's
# forgetting factor per hourly window and starting estimate (L/m2/h/bar).
# The estimate trails a steady decline by about forgetting / (1 - forgetting)
# windows.
SMOOTHING = {"tau_seconds": 30 * 60}
DRIFT_LIMITS = {
    "urn:membrane:skid-1": {"target": 50.0, "slack": 2.0, "limit": 40.0},
    "urn:membrane:skid-2": {"target": 60.0, "slack": 2.0, "limit": 40.0},
}
FIT = {"forgetting": 0.8, "initial": 3.0, "initial_variance": 100.0}


def register(client):
    streams = []
    for skid in ("skid-1", "skid-2"):
        for measurement, unit in (
            ("flux", None),
            ("tmp", PRESSURE_UNIT),
            ("conductivity", CONDUCTIVITY_UNIT),
        ):
            streams.append(
                {
                    "source_id": SOURCE,
                    "stream_name": f"{skid}-{measurement}",
                    "property_uri": f"urn:membrane:{skid}-{measurement}",
                    "unit": unit,
                    "value_kind": "numeric",
                }
            )
    client.register_streams(streams)
    client.insert_graph_file(DIRECTORY / "metadata.ttl", source_id="membrane-layout")


class Smoothed(aq.App):
    """Exponentially weighted mean with time constant ``tau_seconds``, weighted by
    the time since the previous reading."""

    inputs = ("conductivity",)
    outputs = {"smoothed": aq.Output(unit=CONDUCTIVITY_UNIT)}
    window = aq.Pointwise()

    def calculate(self, inputs, context, previous):
        values = inputs["conductivity"]["value"].drop_nulls()
        if values.is_empty():
            return {"smoothed": None}
        value = values.mean()
        if previous.output_time is not None:
            elapsed = context["output_time"] - previous.output_time
            weight = math.exp(-elapsed.total_seconds() / context["parameters"]["tau_seconds"])
            value = weight * previous.value("smoothed") + (1 - weight) * value
        return {"smoothed": value}


class Drift(aq.App):
    """Upper CUSUM of conductivity above ``target`` plus ``slack``, and an
    alarm carrying the statistic while it exceeds ``limit``.

    The statistic returns to zero in normal operation, and a repair stops at
    the first window where it does."""

    inputs = ("conductivity",)
    outputs = {"cusum": aq.Output(unit=CONDUCTIVITY_UNIT), "alarm": aq.Output(unit=CONDUCTIVITY_UNIT)}
    window = aq.Pointwise()

    def calculate(self, inputs, context, previous):
        values = inputs["conductivity"]["value"].drop_nulls()
        if values.is_empty():
            return {"cusum": None, "alarm": None}
        parameters = context["parameters"]
        excess = values.mean() - parameters["target"] - parameters["slack"]
        statistic = max(0.0, previous.value("cusum", 0.0) + excess)
        alarm = statistic if statistic > parameters["limit"] else None
        return {"cusum": statistic, "alarm": alarm}


class Permeability(aq.App):
    """Recursive least-squares estimate of permeability in flux = A x TMP,
    from each window's mean flux and TMP. ``forgetting`` below 1 discounts
    older windows so the estimate follows fouling; the estimate's variance
    is state too, so it is returned beside it."""

    inputs = ("flux", "tmp")
    outputs = {"permeability": aq.Output(), "variance": aq.Output()}
    # One estimate per hour, from that hour's mean flux and TMP.
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context, previous):
        flux = inputs["flux"]["value"].drop_nulls()
        tmp = inputs["tmp"]["value"].drop_nulls()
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


class Residual(aq.App):
    """Expected flux at the output time from the latest permeability estimate
    in the window, and the measured flux's departure from it."""

    inputs = ("flux", "tmp", "permeability")
    outputs = {"expected": aq.Output(), "residual": aq.Output()}
    # Each five-minute reading sees the estimates of the two hours before
    # it, so a stalled fit is not applied indefinitely.
    window = aq.Rolling(lookback="2h", step="5m")

    def calculate(self, inputs, context):
        now = pl.col("time") == context["output_time"]
        flux = inputs["flux"].filter(now)["value"].drop_nulls()
        tmp = inputs["tmp"].filter(now)["value"].drop_nulls()
        estimate = inputs["permeability"].sort("time")["value"].drop_nulls()
        if flux.is_empty() or tmp.is_empty() or estimate.is_empty():
            return {"expected": None, "residual": None}
        expected = estimate[-1] * tmp.mean()
        return {"expected": expected, "residual": flux.mean() - expected}


def apps(client, parameters):
    """One instance of each app per membrane skid."""
    skids = client.query().entity("urn:membrane:MembraneSkid", alias="skid")

    def measured(kind):
        """The skid's point of class ``kind``."""
        return skids.measurement(alias=kind, type=f"urn:membrane:{kind}")

    conductivity = measured("PermeateConductivity")
    flux, tmp = measured("PermeateFlux"), measured("TransmembranePressure")
    return [
        Smoothed(name=SMOOTHED, for_each=skids, inputs={"conductivity": conductivity}, parameters=SMOOTHING),
        Drift(name=DRIFT, for_each=skids, inputs={"conductivity": conductivity}, scope_parameters=DRIFT_LIMITS),
        Permeability(name=PERMEABILITY, for_each=skids, inputs={"flux": flux, "tmp": tmp}, parameters=FIT),
        Residual(
            name=RESIDUAL, for_each=skids,
            inputs={
                "flux": flux, "tmp": tmp,
                # The estimate by app and port, attached to the same skid.
                "permeability": skids.measurement(alias="permeability", app=PERMEABILITY, port="permeability"),
            },
        ),
    ]

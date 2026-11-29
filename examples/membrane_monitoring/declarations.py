"""Membrane-skid apps whose results build on the results before them."""

from pathlib import Path

import acquirium as aq

from . import functions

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


def declarations(client):
    def measured(kind):
        """Each skid's point of class ``kind``."""
        return (client.query().entity("urn:membrane:MembraneSkid", alias="skid")
                .measurement(alias=kind, type=f"urn:membrane:{kind}"))

    def output(unit=None):
        return aq.Output(unit=unit)

    conductivity = measured("PermeateConductivity")
    flux, tmp = measured("PermeateFlux"), measured("TransmembranePressure")
    return [
        aq.App(
            name=SMOOTHED, group="skid", inputs={"conductivity": conductivity},
            outputs={"smoothed": output(CONDUCTIVITY_UNIT)},
            function=functions.smoothed, window=aq.Pointwise(), parameters=SMOOTHING,
        ),
        aq.App(
            name=DRIFT, group="skid", inputs={"conductivity": conductivity},
            outputs={"cusum": output(CONDUCTIVITY_UNIT), "alarm": output(CONDUCTIVITY_UNIT)},
            function=functions.drift, window=aq.Pointwise(), group_parameters=DRIFT_LIMITS,
        ),
        aq.App(
            name=PERMEABILITY, group="skid", inputs={"flux": flux, "tmp": tmp},
            outputs={"permeability": output(), "variance": output()},
            function=functions.permeability,
            # One estimate per hour, from that hour's mean flux and TMP.
            window=aq.FixedBucket("1h"), parameters=FIT,
        ),
        aq.App(
            name=RESIDUAL, group="skid",
            inputs={
                "flux": flux, "tmp": tmp,
                "permeability": (client.query().entity("urn:membrane:MembraneSkid", alias="skid")
                                 .measurement(alias="permeability", app=PERMEABILITY, port="permeability")),
            },
            outputs={"expected": output(), "residual": output()},
            function=functions.residual,
            # Each five-minute reading sees the estimates of the two hours
            # before it, so a stalled fit is not applied indefinitely.
            window=aq.Rolling(lookback="2h", step="5m"),
        ),
    ]


def deploy(client):
    for state in client.deploy(*declarations(client)):
        if state["status"] != "active" or state["error"]:
            raise RuntimeError(f"{state['name']}: {state}")

"""Tank means, the hottest tank in the plant, and a high-temperature alarm.

Each app finds its inputs with a query, and each output attaches to the
entity it was grouped by, so the next app's query finds it there.
"""

import math
from pathlib import Path

import acquirium as aq

from . import transforms

DIRECTORY = Path(__file__).resolve().parent
SOURCE = "soft-sensor-probes"
MEAN = "tank-temperature-mean"
HOTTEST = "hottest-tank"
ALARM = "high-tank-temperature"
PLANT = "urn:soft-sensors:plant"
TANK_A = "urn:soft-sensors:tank-a"
TANK_B = "urn:soft-sensors:tank-b"
TANK = "urn:soft-sensors:Tank"
PLANT_CLASS = "urn:soft-sensors:Plant"
PART_OF = "urn:soft-sensors:partOf"
UNIT = "http://qudt.org/vocab/unit/DEG_C"
QUANTITY = "http://qudt.org/vocab/quantitykind/Temperature"
BUCKET = "10s"
BUCKET_NS = 10_000_000_000  # The streaming producer aligns integer timestamps to it.


def register(client):
    client.register_streams(
        [
            {
                "source_id": SOURCE,
                "stream_name": probe,
                "property_uri": f"urn:soft-sensors:probe-{probe}",
                "unit": UNIT,
                "quantity_kind": QUANTITY,
                "value_kind": "numeric",
                "data_source": SOURCE,
            }
            for probe in ("a1", "a2", "b1")
        ]
    )
    client.insert_graph_file(DIRECTORY / "metadata.ttl", source_id="soft-sensor-layout")


def declarations(client, *, threshold=27.0, functions=transforms):
    """The three apps. ``functions`` is the module that defines their calculations."""
    if isinstance(threshold, bool) or not math.isfinite(threshold):
        raise ValueError("threshold must be a finite number in Celsius")
    output = aq.Output(unit=UNIT, quantity_kind=QUANTITY)
    # Every probe of each tank.
    probes = (client.query().entity(TANK, alias="tank")
              .measurement(alias="temperature", data_source=SOURCE))
    # Each tank's mean, with the plant the tank is part of.
    means = (client.query().entity(TANK, alias="tank")
             .related(PLANT_CLASS, alias="plant", via=[PART_OF])
             .measurement(frm="tank", alias="mean", app=MEAN, port="mean"))
    hottest = (client.query().entity(PLANT_CLASS, alias="plant")
               .measurement(alias="hottest", app=HOTTEST, port="hottest"))
    return [
        aq.App(
            name=MEAN, group="tank", inputs={"temperature": probes}, outputs={"mean": output},
            function=functions.tank_mean, window=aq.FixedBucket(BUCKET),
        ),
        aq.App(
            name=HOTTEST, group="plant", inputs={"mean": means}, outputs={"hottest": output},
            function=functions.hottest_tank, window=aq.Pointwise(),
        ),
        aq.App(
            name=ALARM, group="plant", inputs={"hottest": hottest}, outputs={"alarm": output},
            # Passes the hottest temperature through while it is above the threshold.
            function=functions.high_temperature, window=aq.Pointwise(),
            parameters={"threshold": float(threshold)},
        ),
    ]


def deploy(client, *, threshold=27.0, functions=transforms):
    for state in client.deploy(*declarations(client, threshold=threshold, functions=functions)):
        if state["status"] != "active" or state["error"]:
            raise RuntimeError(f"{state['name']}: {state}")

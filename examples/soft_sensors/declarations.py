"""Tank means, the hottest tank in the plant, and a high-temperature alarm.

The classes define the calculations; ``apps`` binds them to the plant model.
Each tank mean collects that tank's probes, and its output attaches to the
tank. The plant's hottest-tank app collects those means through the
tank-to-plant relationship, and the alarm reads the hottest value of the
same plant. ``acquirium.toml`` installs the three with one ``[[apps]]``
entry, whose ``threshold`` reaches ``apps`` as a parameter.
"""

import math
from pathlib import Path

import acquirium as aq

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


class TankMean(aq.App):
    """Sample-weighted mean of every probe in one tank, per ten-second bucket."""

    collection_inputs = ("temperature",)
    outputs = {"mean": aq.Output(unit=UNIT, quantity_kind=QUANTITY)}
    window = aq.FixedBucket(BUCKET)

    def calculate(self, inputs, context):
        return {"mean": inputs["temperature"]["value"].mean()}


class HottestTank(aq.App):
    """Maximum of the plant's tank means at the same bucket timestamp."""

    collection_inputs = ("mean",)
    outputs = {"hottest": aq.Output(unit=UNIT, quantity_kind=QUANTITY)}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        return {"hottest": inputs["mean"]["value"].max()}


class HighTemperature(aq.App):
    """The hottest temperature while it is above the plant's threshold; otherwise clear."""

    inputs = ("hottest",)
    outputs = {"alarm": aq.Output(unit=UNIT, quantity_kind=QUANTITY)}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        value = inputs["hottest"]["value"].drop_nulls().first()
        return {"alarm": value if value is not None and value > context["parameters"]["threshold"] else None}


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


def apps(client, parameters):
    """The three app instances; ``parameters["threshold"]`` is the alarm limit in Celsius."""
    threshold = parameters.get("threshold", 27.0)
    if isinstance(threshold, bool) or not isinstance(threshold, (int, float)) or not math.isfinite(threshold):
        raise ValueError("threshold must be a finite number in Celsius")
    tanks = client.query().entity(TANK, alias="tank")
    plants = client.query().entity(PLANT_CLASS, alias="plant")
    mean = TankMean(
        name=MEAN, for_each=tanks,
        # Every probe of each tank.
        inputs={"temperature": tanks.measurement(alias="probe", data_source=SOURCE)},
    )
    hottest = HottestTank(
        name=HOTTEST, for_each=plants,
        # Each tank's mean, with the plant the tank is part of.
        inputs={"mean": tanks.related(PLANT_CLASS, alias="plant", via=[PART_OF])
                .measurement(frm="tank", alias="mean", app=MEAN, port="mean")},
    )
    alarm = HighTemperature(
        name=ALARM, for_each=plants, inputs={"hottest": hottest.output("hottest")},
        parameters={"threshold": float(threshold)},
    )
    return [mean, hottest, alarm]

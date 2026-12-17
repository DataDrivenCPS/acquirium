"""Tank means, the hottest tank in the plant, and a high-temperature alarm.

The classes define the calculations, and the instances at the end bind them
to the plant model. Each tank mean collects that tank's probes, and its
output attaches to the tank. The plant's hottest-tank transform collects those
means through the tank-to-plant relationship, and the alarm reads the
hottest value of the same plant. ``acquirium.toml`` installs ``transforms``.
"""

import acquirium as aq

SOURCE = "soft-sensor-probes"
MEAN = "tank-temperature-mean"
HOTTEST = "hottest-tank"
ALARM = "high-tank-temperature"
TANK = "urn:soft-sensors:Tank"
PLANT_CLASS = "urn:soft-sensors:Plant"
PART_OF = "urn:soft-sensors:partOf"
UNIT = "http://qudt.org/vocab/unit/DEG_C"
QUANTITY = "http://qudt.org/vocab/quantitykind/Temperature"
BUCKET = "10s"
THRESHOLD = 27.0  # The alarm limit in Celsius.


class TankMean(aq.Transform):
    """Sample-weighted mean of every probe in one tank, per ten-second bucket."""

    collection_inputs = ("temperature",)
    outputs = {"mean": aq.Output(unit=UNIT, quantity_kind=QUANTITY)}
    window = aq.FixedBucket(BUCKET)

    def calculate(self, inputs, context):
        return {"mean": inputs["temperature"]["value"].mean()}


class HottestTank(aq.Transform):
    """Maximum of the plant's tank means at the same bucket timestamp."""

    collection_inputs = ("mean",)
    outputs = {"hottest": aq.Output(unit=UNIT, quantity_kind=QUANTITY)}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        return {"hottest": inputs["mean"]["value"].max()}


class HighTemperature(aq.Transform):
    """The hottest temperature while it is above the plant's threshold; otherwise clear."""

    inputs = ("hottest",)
    outputs = {"alarm": aq.Output(unit=UNIT, quantity_kind=QUANTITY)}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        value = inputs["hottest"]["value"].drop_nulls().first()
        return {"alarm": value if value is not None and value > context["parameters"]["threshold"] else None}


tanks = aq.Query().entity(TANK, alias="tank")
plants = aq.Query().entity(PLANT_CLASS, alias="plant")
mean = TankMean(
    name=MEAN, for_each=tanks,
    # Every probe of each tank.
    inputs={"temperature": tanks.measurement(alias="probe", data_source=SOURCE)},
)
hottest = HottestTank(
    name=HOTTEST, for_each=plants,
    # Each tank's mean, with the plant the tank is part of.
    inputs={"mean": tanks.related(PLANT_CLASS, alias="plant", via=[PART_OF])
            .measurement(frm="tank", alias="mean", transform=MEAN, port="mean")},
)
alarm = HighTemperature(
    name=ALARM, for_each=plants, inputs={"hottest": hottest.output("hottest")},
    parameters={"threshold": THRESHOLD},
)

transforms = [mean, hottest, alarm]

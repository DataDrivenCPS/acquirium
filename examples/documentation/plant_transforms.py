"""The pump power transform: each pump's mechanical power in kilowatts.

List it in the acquirium.toml beside this file; the server installs it when
it starts, and ``acquirium reload`` installs it again after an edit::

    [[transforms]]
    spec = "plant_transforms.py:pump_power_kw"
"""

import acquirium as aq


class WattsToKilowatts(aq.Transform):
    inputs = ("power",)
    outputs = {"power": aq.Output(
        unit="http://qudt.org/vocab/unit/KiloW",
        quantity_kind="http://qudt.org/vocab/quantitykind/Power",
    )}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        watts = inputs["power"]["value"].first()
        return {"power": None if watts is None else watts / 1000}


# One instance per pump, reading that pump's power. The transform's own outputs,
# which this query would also match, are left out.
pumps = aq.Query().entity("pump", alias="pump")
power = pumps.measurement(alias="power", quantity_kind="power")
pump_power_kw = WattsToKilowatts(name="pump-power-kw", for_each=pumps, inputs={"power": power})

"""The pump power app: each pump's mechanical power in kilowatts.

List it in the acquirium.toml beside this file; the server installs it when
it starts, and ``acquirium reload`` installs it again after an edit::

    [[apps]]
    spec = "plant_apps.py:pump_power_kw"
"""

import acquirium as aq


class WattsToKilowatts(aq.App):
    inputs = ("power",)
    outputs = {"power": aq.Output(
        unit="http://qudt.org/vocab/unit/KiloW",
        quantity_kind="http://qudt.org/vocab/quantitykind/Power",
    )}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        watts = inputs["power"]["value"].first()
        return {"power": None if watts is None else watts / 1000}


def pump_power_kw(acq, parameters):
    # One instance per pump, reading that pump's power. The app's own
    # outputs, which this query would also match, are left out.
    pumps = acq.query().entity("pump", alias="pump")
    return WattsToKilowatts(
        name="pump-power-kw",
        for_each=pumps,
        inputs={"power": pumps.measurement(alias="power", quantity_kind="power")},
    )

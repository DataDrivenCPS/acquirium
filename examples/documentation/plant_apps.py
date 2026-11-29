"""Declaration for the pump power example."""

import acquirium as aq


def watts_to_kilowatts(frame, context):
    watts = frame["value"].first()
    return {"power": None if watts is None else watts / 1000}


def pump_power_kw(acq):
    # One call per pump, with its power readings. The app's own outputs,
    # which this query would also match, are left out.
    power = acq.query().entity("pump", alias="pump").measurement(alias="power", quantity_kind="power")
    return aq.App(
        name="pump-power-kw",
        group="pump",
        inputs={"power": power},
        outputs={"power": aq.Output(
            unit="http://qudt.org/vocab/unit/KiloW",
            quantity_kind="http://qudt.org/vocab/quantitykind/Power",
        )},
        function=watts_to_kilowatts,
        window=aq.Pointwise(),
    )

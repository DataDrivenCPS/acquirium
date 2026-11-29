"""Convert each Fahrenheit reading to a new Celsius measurement."""
import acquirium as aq


def convert(frame, context):
    if frame.is_empty():
        return {"celsius": None}
    fahrenheit = frame["value"][0]
    return {"celsius": (fahrenheit - 32) * 5 / 9}


def fahrenheit_to_celsius(client, parameters):
    temperature = client.query().measurement(alias="temperature", unit="http://qudt.org/vocab/unit/DEG_F")
    return aq.App(
        name="fahrenheit-to-celsius",
        group="temperature",
        inputs={"temperature": temperature},
        outputs={"celsius": aq.Output(unit="http://qudt.org/vocab/unit/DEG_C")},
        function=convert,
        window=aq.Pointwise(),
    )

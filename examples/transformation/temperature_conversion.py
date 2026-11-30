"""Convert each Fahrenheit reading to a new Celsius measurement.

Install it with a configuration entry::

    [[apps]]
    spec = "temperature_conversion.py:fahrenheit_to_celsius"
"""
import acquirium as aq

FAHRENHEIT = "http://qudt.org/vocab/unit/DEG_F"
CELSIUS = "http://qudt.org/vocab/unit/DEG_C"


class FahrenheitToCelsius(aq.App):
    inputs = ("temperature",)
    outputs = {"celsius": aq.Output(unit=CELSIUS)}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        frame = inputs["temperature"]
        if frame.is_empty():
            return {"celsius": None}
        return {"celsius": (frame["value"][0] - 32) * 5 / 9}


def fahrenheit_to_celsius(client, parameters):
    """One instance per Fahrenheit measurement; each output is scoped by its point."""
    temperature = client.query().measurement(alias="temperature", unit=FAHRENHEIT)
    return FahrenheitToCelsius(
        name="fahrenheit-to-celsius", for_each=temperature, inputs={"temperature": temperature},
    )

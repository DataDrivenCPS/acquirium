"""Convert each Fahrenheit reading to a new Celsius measurement.

Install it with a configuration entry::

    [[transforms]]
    spec = "temperature_conversion.py:fahrenheit_to_celsius"
"""
import acquirium as aq

FAHRENHEIT = "http://qudt.org/vocab/unit/DEG_F"
CELSIUS = "http://qudt.org/vocab/unit/DEG_C"


class FahrenheitToCelsius(aq.Transform):
    inputs = ("temperature",)
    outputs = {"celsius": aq.Output(unit=CELSIUS)}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        frame = inputs["temperature"]
        if frame.is_empty():
            return {"celsius": None}
        return {"celsius": (frame["value"][0] - 32) * 5 / 9}


temperature = aq.Query().measurement(alias="temperature", unit=FAHRENHEIT)
# One instance per Fahrenheit measurement; each output is scoped by its point.
fahrenheit_to_celsius = FahrenheitToCelsius(
    name="fahrenheit-to-celsius", for_each=temperature, inputs={"temperature": temperature},
)

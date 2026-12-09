"""Express every temperature measurement in degrees Celsius.

List it in acquirium.toml; the server installs it when it starts, and
``acquirium reload`` installs it again after an edit::

    [[transforms]]
    spec = "scripts/transforms/temperature_normalization.py:temperature_normalization"
"""
import acquirium as aq

CELSIUS = "http://qudt.org/vocab/unit/DEG_C"


class Normalize(aq.CanonicalTransform):
    window = aq.Pointwise()

    def calculate(self, readings, context):
        # unit= has already converted each stream to Celsius.
        return readings.select("time", "value")


temperature = aq.Query().measurement(alias="temperature", quantity_kind="temperature")
temperature_normalization = Normalize(name="temperature-normalization", measurement=temperature, unit=CELSIUS)

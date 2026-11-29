"""Express every temperature measurement in degrees Celsius."""
import acquirium as aq

CELSIUS = "http://qudt.org/vocab/unit/DEG_C"


def normalize(frame, context):
    # The canonical's unit= converts each stream to Celsius before this runs.
    return frame.select("time", "value")


def temperature_normalization(client, parameters):
    temperature = client.query().measurement(alias="temperature", quantity_kind="temperature")
    return aq.Canonical(name="temperature-normalization", measurement=temperature,
                        function=normalize, window=aq.Pointwise(), unit=CELSIUS)

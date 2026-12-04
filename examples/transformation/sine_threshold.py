"""Keep the sine wave's readings above 0.5.

Install it by adding an entry to acquirium.toml and running ``acquirium reload``::

    [[transforms]]
    spec = "sine_threshold.py:high_wave"
"""

import acquirium as aq


class Threshold(aq.Transform):
    """The complete threshold result for one input timestamp."""

    inputs = ("wave",)
    outputs = {"high": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        value = inputs["wave"]["value"].drop_nulls().first()
        return {"high": value if value is not None and value > 0.5 else None}


wave = aq.Query().measurement(alias="wave", uri="urn:example:sine-wave")
# One instance for the sine wave; its output attaches to the wave's point.
high_wave = Threshold(name="high-wave", for_each=wave, inputs={"wave": wave})

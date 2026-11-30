"""Six chained turbidity soft sensors over the synthetic plant.

    raw turbidity at each location
      -> bulk-turbidity-snap         1-minute averages
      -> bulk-turbidity-fill         fill gaps shorter than 2 hours
           -> bulk-plant-turbidity   plant-wide mean / max / locations reporting
           -> bulk-turbidity-high    alarm when above the location's threshold
                -> bulk-turbidity-sustained     alarm on for N minutes straight
                     -> bulk-plant-turbidity-alarms  locations in sustained alarm

The classes are the calculations; each app's identity is this whole file.
``soft_sensors`` binds them to the plant: the per-location apps have one
instance per location and attach their outputs there, so the next app's
query finds them through the location. The run script's configuration
installs them with one ``[[apps]]`` entry.
"""

from datetime import timedelta

import polars as pl

import acquirium as aq

SOURCE = "bulk-ingest"

MINUTE = 60 * 1_000_000_000
# Gaps shorter than this are filled by linear interpolation; the fill app
# reads it back as its window's lookback.
MAX_GAP = timedelta(hours=2)

NTU = "http://qudt.org/vocab/unit/NTU"
TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"

# High-turbidity thresholds in NTU per location.
THRESHOLDS_NTU = {
    "urn:bulk/loc-0": 5.0,
    "urn:bulk/loc-1": 5.0,
    "urn:bulk/loc-2": 0.5,
    "urn:bulk/loc-3": 0.3,
}
# Minutes a location must stay high before its sustained alarm fires. The
# sustained app's window covers the longest of these.
SUSTAINED_MINUTES = {
    "urn:bulk/loc-0": 15,
    "urn:bulk/loc-1": 15,
    "urn:bulk/loc-2": 15,
    "urn:bulk/loc-3": 5,
}

TURBIDITY_OUTPUT = aq.Output(unit=NTU, quantity_kind=TURBIDITY)
COUNT = aq.Output()


class SnapToMinute(aq.App):
    """Average the raw readings in one 1-minute bucket."""

    inputs = ("turbidity",)
    outputs = {"turbidity": TURBIDITY_OUTPUT}
    window = aq.FixedBucket("1m")

    def calculate(self, inputs, context):
        frame = inputs["turbidity"]
        if frame.is_empty():
            return {"turbidity": None}
        return {"turbidity": frame["value"].mean()}


class FillGaps(aq.App):
    """Keep the snapped value at this minute, or interpolate across a gap
    shorter than the window looks back."""

    inputs = ("snapped",)
    outputs = {"turbidity": TURBIDITY_OUTPUT}
    window = aq.Rolling(lookback=MAX_GAP, step="1m", lookahead=MAX_GAP)

    def calculate(self, inputs, context):
        t = context["output_time"]
        max_gap = t - context["window_start"]
        readings = inputs["snapped"].sort("time")

        exact = readings.filter(pl.col("time") == t)
        if not exact.is_empty():
            return {"turbidity": exact["value"][0]}

        before = readings.filter(pl.col("time") < t).tail(1)
        after = readings.filter(pl.col("time") > t).head(1)
        if before.is_empty() or after.is_empty():
            return {"turbidity": None}

        t0, v0 = before["time"][0], before["value"][0]
        t1, v1 = after["time"][0], after["value"][0]
        if t1 - t0 >= max_gap:
            return {"turbidity": None}
        return {"turbidity": v0 + (v1 - v0) * (t - t0) / (t1 - t0)}


class PlantTurbidity(aq.App):
    """Combine every location's filled turbidity at the same minute."""

    collection_inputs = ("filled",)
    outputs = {"mean": TURBIDITY_OUTPUT, "max": TURBIDITY_OUTPUT, "reporting": COUNT}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        frame = inputs["filled"]
        if frame.is_empty():
            return {"mean": None, "max": None, "reporting": None}
        return {"mean": frame["value"].mean(), "max": frame["value"].max(), "reporting": frame.height}


class HighTurbidity(aq.App):
    """1 when turbidity is above this location's ``threshold``, otherwise 0."""

    inputs = ("filled",)
    outputs = {"alarm": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        frame = inputs["filled"]
        if frame.is_empty():
            return {"alarm": None}
        return {"alarm": 1 if frame["value"][0] > context["parameters"]["threshold"] else 0}


class SustainedHighTurbidity(aq.App):
    """1 when the high alarm was on for every minute of the last ``sustained_minutes``."""

    inputs = ("high",)
    outputs = {"alarm": aq.Output()}
    window = aq.Rolling(lookback="15m", step="1m")

    def calculate(self, inputs, context):
        frame = inputs["high"]
        t = context["output_time"]
        # Only report at minutes that have an alarm value, so output stops with the data.
        if frame.filter(pl.col("time") == t).is_empty():
            return {"alarm": None}
        minutes = context["parameters"]["sustained_minutes"]
        span = frame.filter(pl.col("time") >= t - timedelta(minutes=minutes))
        # Both ends are included, so N minutes holds N + 1 samples.
        every_minute_high = span.height == minutes + 1 and span["value"].min() == 1
        return {"alarm": 1 if every_minute_high else 0}


class PlantAlarms(aq.App):
    """Count locations in sustained alarm at this minute."""

    collection_inputs = ("sustained",)
    outputs = {"locations": COUNT}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        # Sustained alarms are 0 or 1, so their sum counts the locations in alarm.
        values = inputs["sustained"]["value"].drop_nulls()
        return {"locations": None if values.is_empty() else values.sum()}


def raw_turbidity(client):
    """The analysers' turbidity, with the location each one measures."""
    return (client.query().measurement(alias="turbidity", quantity_kind=TURBIDITY, data_source=SOURCE)
            .context(alias="location"))


def soft_sensors(client, parameters):
    locations = raw_turbidity(client)

    def at_location(app, port):
        """An earlier app's output at each location; it attached there."""
        return client.query().measurement(alias=port, app=app, port=port).context(alias="location")

    def everywhere(app, port):
        return client.query().measurement(alias=port, app=app, port=port)

    return [
        SnapToMinute(name="bulk-turbidity-snap", for_each=locations, inputs={"turbidity": locations}),
        FillGaps(name="bulk-turbidity-fill", for_each=locations,
                 inputs={"snapped": at_location("bulk-turbidity-snap", "turbidity")}),
        PlantTurbidity(name="bulk-plant-turbidity", inputs={"filled": everywhere("bulk-turbidity-fill", "turbidity")}),
        HighTurbidity(name="bulk-turbidity-high", for_each=locations,
                      inputs={"filled": at_location("bulk-turbidity-fill", "turbidity")},
                      scope_parameters={location: {"threshold": ntu} for location, ntu in THRESHOLDS_NTU.items()}),
        SustainedHighTurbidity(
            name="bulk-turbidity-sustained", for_each=locations,
            inputs={"high": at_location("bulk-turbidity-high", "alarm")},
            scope_parameters={location: {"sustained_minutes": minutes}
                              for location, minutes in SUSTAINED_MINUTES.items()},
        ),
        PlantAlarms(name="bulk-plant-turbidity-alarms",
                    inputs={"sustained": everywhere("bulk-turbidity-sustained", "alarm")}),
    ]

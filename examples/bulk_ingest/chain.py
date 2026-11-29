"""Six chained turbidity soft sensors over the synthetic plant.

    raw turbidity at each location
      -> bulk-turbidity-snap         1-minute averages
      -> bulk-turbidity-fill         fill gaps shorter than 2 hours
           -> bulk-plant-turbidity   plant-wide mean / max / locations reporting
           -> bulk-turbidity-high    alarm when above the location's threshold
                -> bulk-turbidity-sustained     alarm on for N minutes straight
                     -> bulk-plant-turbidity-alarms  locations in sustained alarm
"""

from datetime import timedelta

import acquirium as aq

from . import transforms

SOURCE = "bulk-ingest"

MINUTE = 60 * 1_000_000_000
# Gaps shorter than this are filled by linear interpolation; fill_gaps reads
# it back as its window's lookback.
MAX_GAP = timedelta(hours=2)

NTU = "http://qudt.org/vocab/unit/NTU"
TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"

# Minutes a location must stay high before its sustained alarm fires. The
# sustained app's window covers the longest of these.
SUSTAINED_MINUTES = {
    "urn:bulk/loc-0": 15,
    "urn:bulk/loc-1": 15,
    "urn:bulk/loc-2": 15,
    "urn:bulk/loc-3": 5,
}

turbidity = aq.Output(unit=NTU, quantity_kind=TURBIDITY)
count = aq.Output()


def raw_turbidity(client):
    """The analysers' turbidity, with the location each one measures."""
    return (client.query().measurement(alias="turbidity", quantity_kind=TURBIDITY, data_source=SOURCE)
            .context(alias="location"))


def soft_sensors(client):
    def at_location(app, port):
        """An earlier app's output at each location; it attached there."""
        return client.query().measurement(alias=port, app=app, port=port).context(alias="location")

    def everywhere(app, port):
        return client.query().measurement(alias=port, app=app, port=port)

    return [
        aq.App(
            name="bulk-turbidity-snap", group="location",
            inputs={"turbidity": raw_turbidity(client)}, outputs={"turbidity": turbidity},
            function=transforms.snap_to_minute, window=aq.FixedBucket("1m"),
        ),
        aq.App(
            name="bulk-turbidity-fill", group="location",
            inputs={"snapped": at_location("bulk-turbidity-snap", "turbidity")},
            outputs={"turbidity": turbidity}, function=transforms.fill_gaps,
            window=aq.Rolling(lookback=MAX_GAP, step="1m", lookahead=MAX_GAP),
        ),
        aq.App(
            name="bulk-plant-turbidity", group=aq.ALL,
            inputs={"filled": everywhere("bulk-turbidity-fill", "turbidity")},
            outputs={"mean": turbidity, "max": turbidity, "reporting": count},
            function=transforms.plant_turbidity, window=aq.Pointwise(),
        ),
        aq.App(
            name="bulk-turbidity-high", group="location",
            inputs={"filled": at_location("bulk-turbidity-fill", "turbidity")},
            outputs={"alarm": aq.Output()}, function=transforms.high_turbidity, window=aq.Pointwise(),
        ),
        aq.App(
            name="bulk-turbidity-sustained", group="location",
            inputs={"high": at_location("bulk-turbidity-high", "alarm")},
            outputs={"alarm": aq.Output()}, function=transforms.sustained_high_turbidity,
            window=aq.Rolling(lookback="15m", step="1m"),
            group_parameters={location: {"sustained_minutes": minutes}
                              for location, minutes in SUSTAINED_MINUTES.items()},
        ),
        aq.App(
            name="bulk-plant-turbidity-alarms", group=aq.ALL,
            inputs={"sustained": everywhere("bulk-turbidity-sustained", "alarm")},
            # Sustained alarms are 0 or 1, so their sum counts the locations in alarm.
            outputs={"locations": count}, function=transforms.plant_alarms, window=aq.Pointwise(),
        ),
    ]

"""Run 5_a_full_example first, in the same folder.

Then add the pump power transform to that folder's acquirium.toml, creating the
file if it does not exist:

    [[transforms]]
    spec = "plant_transforms.py:pump_power_kw"
"""

import acquirium as aq
from plant_transforms import pump_power_kw

# The server installs the transforms acquirium.toml lists as it starts.
acq = aq.init()
try:
    # One instance per pump, each with the stream its input matched.
    for instance in acq.inspect_transform("pump-power-kw")["transform"]["instances"]:
        print(instance["scope"], instance["status"], instance["inputs"]["power"]["matches"])

    readings = acq.query().entity("pump", alias="pump").measurement(transform="pump-power-kw")
    print(readings.dataframe(shape="narrow", limit=3))

    # A new reading is converted as it arrives.
    result = acq.insert_timeseries(
        source_id="csv-data", stream_name="P1-mechanical-power",
        rows=[("2026-01-01", 1_200_000.0)],
    )
    acq.wait(result["receipts"][-1])
    print(readings.dataframe(shape="narrow", start="2026-01-01"))

    # Preview shows what installing a changed declaration would do, without
    # installing it: here, the same transform, so nothing is recalculated.
    print(acq.preview(pump_power_kw))
finally:
    aq.shutdown()

"""Run 5_a_full_example first, in the same folder.

Then add the pump power transform to that folder's acquirium.toml, creating the
file if it does not exist:

    [[transforms]]
    spec = "plant_transforms.py:pump_power_kw"
"""

import acquirium as aq
from plant_transforms import pump_power_kw

acq = aq.init()
try:
    # The plant model identifies pump P1 as urn:swro/P1.
    conversion = acq.list_transforms()["pump-power-kw"]
    conversion.wait()
    kw = conversion.instance("urn:swro/P1").outputs["power"]

    # Read the converted sample once live evaluation reaches this write.
    at = "2026-01-01T00:00:00Z"
    result = acq.insert_timeseries("csv-data", "P1-mechanical-power", [(at, 1_200_000.0)])
    print(kw.dataframe(start=at, end=at, after=result)["value"].item())  # 1200.0

    # Previewing the installed declaration needs no recalculation.
    print(acq.preview(pump_power_kw))
finally:
    aq.shutdown()

"""Follow stateful membrane monitoring through a late spike, its deletion, and a late flux reading.

Run from this directory:

    uv run --locked python run.py

The server installs the four transforms acquirium.toml lists when it starts.
They wait for the skids' measurements and start once they are registered.
"""

import math
import tempfile

import acquirium as aq
from acquirium.transforms import output_reference

SOURCE = "membrane-skids"
MINUTE = 60_000_000_000
HOUR = 60 * MINUTE
SKIDS = ("urn:membrane:skid-1", "urn:membrane:skid-2")
# The output each transform's instances publish, one per skid.
OUTPUTS = [
    ("permeate-conductivity-smoothed", "smoothed"),
    ("permeate-conductivity-drift", "alarm"),
    ("membrane-permeability", "permeability"),
    ("permeate-flux-residual", "residual"),
]

# A temporary server, so every run starts from an empty history.
client = aq.init("acquirium.toml", data_dir=tempfile.mkdtemp(prefix="acquirium-membrane-"), timeout=180)

# Flux, transmembrane pressure and permeate conductivity for each skid.
# metadata.ttl gives each point its class, which the transforms' queries read.
client.register_streams([
    {
        "source_id": SOURCE,
        "stream_name": f"{skid}-{measurement}",
        "property_uri": f"urn:membrane:{skid}-{measurement}",
        "unit": unit,
        "value_kind": "numeric",
    }
    for skid in ("skid-1", "skid-2")
    for measurement, unit in (
        ("flux", None),
        ("tmp", "http://qudt.org/vocab/unit/BAR"),
        ("conductivity", "http://qudt.org/vocab/unit/MicroS-PER-CentiM"),
    )
])
client.insert_graph_file("metadata.ttl", source_id="membrane-layout")

# Twelve hours of readings every five minutes. Skid 1 fouls: its permeability
# falls from 3.0 to 2.45 L/m2/h/bar, and its permeate conductivity rises from
# 08:00. Skid 2 holds 2.5 L/m2/h/bar and 60 uS/cm.
streams = {}
for step in range(12 * 12):
    time = step * 5 * MINUTE
    hour = time / HOUR
    tmp = 2.0 + 0.2 * math.sin(step / 5)
    noise = 0.5 * math.sin(step * 1.7)
    for skid, permeability, conductivity in (
        ("skid-1", 3.0 - 0.05 * hour, 50.0 + (8.0 if hour >= 8 else 0.0)),
        ("skid-2", 2.5, 60.0),
    ):
        streams.setdefault(f"{skid}-tmp", []).append((time, tmp))
        streams.setdefault(f"{skid}-flux", []).append((time, permeability * tmp))
        streams.setdefault(f"{skid}-conductivity", []).append((time, conductivity + noise))
client.wait(client.insert_timeseries_batch(SOURCE, streams)["receipts"][0])
print("\nInitial readings: row counts, and the values on the hour")
for transform, port in OUTPUTS:
    for skid in SKIDS:
        data = client.stream(uri=output_reference(transform, skid, port)).dataframe()
        hourly = [round(v, 2) for t, v in zip(data["time"], data["value"]) if t.minute == 0]
        print(f"  {transform}/{port} {skid}: {len(data)} rows; {hourly}")

# A late spike: every later smoothed value changes, and the drift statistic
# until it returns to zero.
spike = 2 * HOUR + 150_000_000_000
client.wait(client.insert_timeseries(SOURCE, "skid-2-conductivity", [(spike, 120.0)])["receipts"][0])
print("\nA late conductivity spike on skid 2")
for transform, port in OUTPUTS:
    for skid in SKIDS:
        data = client.stream(uri=output_reference(transform, skid, port)).dataframe()
        hourly = [round(v, 2) for t, v in zip(data["time"], data["value"]) if t.minute == 0]
        print(f"  {transform}/{port} {skid}: {len(data)} rows; {hourly}")

# Deleting the spike restores every earlier result.
client.wait(client.delete_timeseries(SOURCE, "skid-2-conductivity", [spike]))
print("\nThe spike deleted")
for transform, port in OUTPUTS:
    for skid in SKIDS:
        data = client.stream(uri=output_reference(transform, skid, port)).dataframe()
        hourly = [round(v, 2) for t, v in zip(data["time"], data["value"]) if t.minute == 0]
        print(f"  {transform}/{port} {skid}: {len(data)} rows; {hourly}")

# A late flux reading changes its hour's permeability and every later one,
# and with them every later residual.
client.wait(client.insert_timeseries(SOURCE, "skid-1-flux", [(5 * HOUR + MINUTE, 3.0)])["receipts"][0])
print("\nA late flux reading on skid 1")
for transform, port in OUTPUTS:
    for skid in SKIDS:
        data = client.stream(uri=output_reference(transform, skid, port)).dataframe()
        hourly = [round(v, 2) for t, v in zip(data["time"], data["value"]) if t.minute == 0]
        print(f"  {transform}/{port} {skid}: {len(data)} rows; {hourly}")

aq.shutdown()

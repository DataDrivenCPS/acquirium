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

def report(client, title):
    """Display the same hourly sample at each step and retain the full frames."""
    print(f"\n{title}")
    frames = {}
    for transform, port in OUTPUTS:
        for skid in SKIDS:
            data = client.stream(uri=output_reference(transform, skid, port)).dataframe()
            frames[transform, skid] = data
            hourly = [round(v, 2) for t, v in zip(data["time"], data["value"]) if t.minute == 0]
            print(f"  {transform}/{port} {skid}: {len(data)} rows; {hourly}")
    return frames


def run(client):
    """Load the example, then check the results after each change."""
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
    result = client.insert_timeseries_batch(SOURCE, streams)
    client.wait(result, built=True)
    baseline = report(client, "Initial readings: row counts, and the values on the hour")

    # A late spike: every later smoothed value changes, and the drift statistic
    # until it returns to zero.
    spike = 2 * HOUR + 150_000_000_000
    result = client.insert_timeseries(SOURCE, "skid-2-conductivity", [(spike, 120.0)])
    client.wait(result, built=True)
    changed = report(client, "A late conductivity spike on skid 2")

    key = (OUTPUTS[0][0], SKIDS[1])
    assert not changed[key].equals(baseline[key])

    # Deleting the spike restores every earlier result.
    client.wait(client.delete_timeseries(SOURCE, "skid-2-conductivity", [spike]))
    restored = report(client, "The spike deleted")

    for key, frame in baseline.items():
        assert restored[key].equals(frame), key

    # A late flux reading changes its hour's permeability and every later one,
    # and with them every later residual.
    result = client.insert_timeseries(SOURCE, "skid-1-flux", [(5 * HOUR + MINUTE, 3.0)])
    client.wait(result, built=True)
    late = report(client, "A late flux reading on skid 1")
    key = (OUTPUTS[2][0], SKIDS[0])
    assert not late[key].equals(baseline[key])


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        try:
            run(aq.init("acquirium.toml", data_dir=directory, timeout=180))
        finally:
            aq.shutdown()

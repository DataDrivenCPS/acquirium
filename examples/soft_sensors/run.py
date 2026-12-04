"""Follow tank means, the hottest tank and its alarm through late and changed data.

Run from this directory:

    uv run --locked python run.py

The server installs the three transforms acquirium.toml lists when it starts.
They have no instances until the probes and the plant layout exist.
"""

import tempfile

import acquirium as aq
from acquirium.transforms import output_reference

SOURCE = "soft-sensor-probes"
# Each output stream: the transform, the tank or plant its instance is for, and the port.
OUTPUTS = [
    ("tank-temperature-mean", "urn:soft-sensors:tank-a", "mean"),
    ("tank-temperature-mean", "urn:soft-sensors:tank-b", "mean"),
    ("hottest-tank", "urn:soft-sensors:plant", "hottest"),
    ("high-tank-temperature", "urn:soft-sensors:plant", "alarm"),
]

# A temporary server, so every run starts from an empty history.
client = aq.init("acquirium.toml", data_dir=tempfile.mkdtemp(prefix="acquirium-soft-sensors-"), timeout=180)

# Three probes, a1 and a2 in tank A and b1 in tank B.
client.register_streams([
    {
        "source_id": SOURCE,
        "stream_name": probe,
        "property_uri": f"urn:soft-sensors:probe-{probe}",
        "unit": "http://qudt.org/vocab/unit/DEG_C",
        "quantity_kind": "http://qudt.org/vocab/quantitykind/Temperature",
        "value_kind": "numeric",
        "data_source": SOURCE,
    }
    for probe in ("a1", "a2", "b1")
])
client.insert_graph_file("metadata.ttl", source_id="soft-sensor-layout")

# One reading per probe in the first ten-second bucket. Tank A's mean is 30 °C,
# above the 27 °C alarm limit.
receipt = client.insert_timeseries_batch(SOURCE, {
    "a1": [(1_000_000_000, 20)],
    "a2": [(2_000_000_000, 40)],
    "b1": [(3_000_000_000, 24)],
})["receipts"][0]
client.wait(receipt)
print("\nInitial readings")
for transform, scope, port in OUTPUTS:
    values = client.stream(uri=output_reference(transform, scope, port)).dataframe()["value"].to_list()
    print(f"  {transform} {scope}: {values}")

# A late reading for a1 lands in the same bucket and lowers tank A's mean.
client.wait(client.insert_timeseries(SOURCE, "a1", [(500_000_000, 26)])["receipts"][0])
print("\nA late reading")
for transform, scope, port in OUTPUTS:
    values = client.stream(uri=output_reference(transform, scope, port)).dataframe()["value"].to_list()
    print(f"  {transform} {scope}: {values}")

# Correcting a2's reading brings the hottest tank below the limit and clears the alarm.
client.wait(client.insert_timeseries(SOURCE, "a2", [(2_000_000_000, 20)])["receipts"][0])
print("\nA corrected reading")
for transform, scope, port in OUTPUTS:
    values = client.stream(uri=output_reference(transform, scope, port)).dataframe()["value"].to_list()
    print(f"  {transform} {scope}: {values}")

# Moving probe a2 to tank B recalculates both tanks' history.
client.sparql_update(
    """
    DELETE DATA { <urn:soft-sensors:tank-a>
        <http://data.ashrae.org/standard223#hasProperty> <urn:soft-sensors:probe-a2> };
    INSERT DATA { <urn:soft-sensors:tank-b>
        <http://data.ashrae.org/standard223#hasProperty> <urn:soft-sensors:probe-a2> }
    """,
    source_id="soft-sensor-layout",
)
print("\nProbe a2 moved to tank B")
for transform, scope, port in OUTPUTS:
    values = client.stream(uri=output_reference(transform, scope, port)).dataframe()["value"].to_list()
    print(f"  {transform} {scope}: {values}")

# Deleting b1's reading leaves a2's alone in tank B.
client.wait(client.delete_timeseries(SOURCE, "b1", [3_000_000_000]))
print("\nb1's reading deleted")
for transform, scope, port in OUTPUTS:
    values = client.stream(uri=output_reference(transform, scope, port)).dataframe()["value"].to_list()
    print(f"  {transform} {scope}: {values}")

aq.shutdown()

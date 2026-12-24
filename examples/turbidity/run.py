"""Follow faults, spikes, a gap, and a late correction through the turbidity alarm.

Run from this directory:

    uv run --locked python run.py

The server installs the cleaner and the alarm acquirium.toml lists when it
starts. They wait until the plant's turbidity measurements exist.
"""

from samples import LOCATIONS, MINUTE, START, readings
import tempfile

import acquirium as aq

SOURCE = "turbidity-analysers"


def run(client):
    """Load the example, then check the results after each change."""
    client.insert_graph_file("model.ttl", source_id="turbidity-plant")
    client.register_streams([{
        "source_id": SOURCE,
        "stream_name": location,
        "property_uri": f"urn:turbidity:{location}-turbidity",
        "unit": "http://qudt.org/vocab/unit/NTU",
        "quantity_kind": "http://qudt.org/vocab/quantitykind/Turbidity",
        "value_kind": "numeric",
        "data_source": SOURCE,
    } for location in LOCATIONS])

    # Twenty-five minutes of readings, two a minute. Filter 3 runs high from
    # 00:02 to 00:20, reports a fault, misses a minute, and sees a spike.
    streams = {name: readings(name, normal) for name, normal in LOCATIONS.items()}

    # Load the baseline and save its published epoch.
    receipt = client.insert_timeseries_batch(SOURCE, streams)["receipts"][-1]
    first_epoch = client.wait(receipt, built=True)["epoch"]

    # Resolve Filter 3's alarm stream for current and historical reads.
    alarm_uri = (
        client.query()
        .entity(uri="urn:turbidity:filter-3")
        .measurement(transform="turbidity-alarm")
        .data()
        .stream_info()["stream_uri"]
        .item()
    )
    alarm = client.stream(uri=alarm_uri)
    baseline = alarm.dataframe(epoch=first_epoch)
    assert baseline["value"].sum() == 5
    print(f"Alarm minutes before the late readings: {baseline['value'].sum():.0f}")

    # Start late insert
    # The missing readings show a brief dip below the alarm limit.
    missing_minute = START + 10 * MINUTE
    receipt = client.insert_timeseries(SOURCE, "filter-3", [
        (missing_minute, 0.15),
        (missing_minute + MINUTE / 2, 0.25),
    ])["receipts"][-1]
    client.wait(receipt, built=True)
    # End late insert

    # Compare the updated alarm with the original snapshot.
    updated = alarm.dataframe()
    assert updated.height == baseline.height and updated["value"].sum() == 0
    print(f"Alarm minutes after the late readings: {updated['value'].sum():.0f}")
    earlier = alarm.dataframe(epoch=first_epoch)
    assert earlier.equals(baseline)
    print(f"Alarm minutes in the original snapshot: {earlier['value'].sum():.0f}")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        try:
            run(aq.init("acquirium.toml", data_dir=directory, timeout=180))
        finally:
            aq.shutdown()

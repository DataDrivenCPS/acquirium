"""Try one day of hourly building scores, then check them against a worker.

Run from this directory with `uv run --locked python run.py`. The first
trial needs only the local frame. The rest of the example uses a temporary
server with the reference calculation listed in acquirium.toml.
"""

import tempfile

import polars as pl
from polars.testing import assert_frame_equal

import acquirium as aq
from acquirium.internals.timestamps import time_ns
from acquirium.transforms import output_reference

from declarations import ACTIVE_FROM, ACTIVE_UNTIL, PCAScore, SCORE, SOURCE, buildings, score
from readings import SENSORS, readings

DAY = 86_400_000_000_000
HQ = "urn:building-pca:hq"


def load(client, times, series):
    """Give the temporary server the same four sensors and two years of history."""
    client.register_streams([
        {"source_id": SOURCE, "stream_name": name, "property_uri": f"urn:building-pca:{name}",
         "value_kind": "numeric", "data_source": SOURCE}
        for name in SENSORS
    ])
    client.insert_graph_file("metadata.ttl", source_id="building-pca-layout")
    for start in range(0, len(times), 2_000):
        batch = {name: list(zip(times[start:start + 2_000].tolist(), values[start:start + 2_000].tolist()))
                 for name, values in series.items()}
        result = client.insert_timeseries_batch(SOURCE, batch)
    client.wait(result, built=True, timeout=120)
    print(f"Loaded {len(times) * len(SENSORS):,} readings from 2024 through 2025.")


def training_frame(times, series):
    """Select the scoring day and exactly the lookback the offline trial needs."""
    # Supply the training history even though we only want October 1 scores.
    keep = (times >= time_ns(ACTIVE_FROM) - 30 * DAY) & (times < time_ns(ACTIVE_UNTIL))
    return pl.DataFrame({"time": times[keep], **{
        str(aq.Stream.from_source(SOURCE, name)): values[keep] for name, values in series.items()}})


def run(directory):
    """Compare two PCA models without changing the installed reference."""
    times, series = readings()
    frame = training_frame(times, series)
    local = PCAScore.simulate(inputs={"sensors": frame}, parameters={"components": 2},
                              start=ACTIVE_FROM, end=ACTIVE_UNTIL, scope=HQ)["score"]
    print(f"Calculated {local.height} hourly scores offline.")

    client = aq.init("acquirium.toml", data_dir=directory, timeout=180)
    load(client, times, series)
    (building,) = client.scopes(score, ready_only=True)
    assert client.scopes(SCORE) == [building] == [HQ]
    trial = client.simulate(score, scope=building, start=ACTIVE_FROM, end=ACTIVE_UNTIL)["score"]
    deployed = client.stream(uri=output_reference(SCORE, building, "score")).dataframe()
    assert_frame_equal(local, trial, check_exact=True)
    assert_frame_equal(trial.select("time", "value"), deployed, check_exact=True)
    print("The offline trial, stored-input trial and deployed scores agree.")

    # Change the model for this call only. At noon the meter stops following flow.
    compared = client.simulate(score, scope=building, start=ACTIVE_FROM, end=ACTIVE_UNTIL,
                               parameters={"components": 1}, compare=True)["score"]
    print("\nUTC   installed  one component  difference")
    for row in compared.iter_rows(named=True):
        print(f"{row['time']:%H:%M} {row['stored']:10.3f} {row['simulated']:14.3f} {row['difference']:11.3f}")

    # A deployment preview estimates work without running calculate.
    unbounded = PCAScore(name=SCORE, for_each=buildings,
                         inputs={"sensors": buildings.measurement(alias="sensor", data_source=SOURCE)},
                         parameters={"components": 2})
    (preview,) = client.preview(unbounded)
    (work,) = [item["work"] for item in preview["instances"]]
    print(f"Removing the bounds would evaluate up to {work['windows']:,} windows "
          f"reading {work['input_rows']:,} rows.")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="acquirium-building-pca-") as directory:
        try:
            run(directory)
        finally:
            aq.shutdown()

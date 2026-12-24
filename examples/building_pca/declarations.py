"""An hourly PCA anomaly score for one building, active for one day.

Each score fits principal components to the building's sensors over the
previous 30 days and reports how badly they reconstruct the last hour.
``active_from`` and ``active_until`` limit the transform to the hours of
1 October 2025: on a two-year archive, only those 24 windows run, and each
still reads its full 30 days of training context. ``acquirium.toml``
installs ``transforms``.
"""

import numpy as np

import acquirium as aq

SOURCE = "building-pca-sensors"
BUILDING = "urn:building-pca:Building"
SCORE = "building-pca-score"
# The day to score, as absolute UTC times; the end is exclusive.
ACTIVE_FROM = "2025-10-01T00:00:00Z"
ACTIVE_UNTIL = "2025-10-02T00:00:00Z"


class PCAScore(aq.Transform):
    """Mean squared reconstruction error of the last hour under a PCA of the
    preceding 30 days, with the sensors standardized on the training days."""

    collection_inputs = ("sensors",)
    outputs = {"score": aq.Output()}
    window = aq.Rolling(lookback="30d", step="1h")

    def calculate(self, inputs, context):
        frame = inputs["sensors"].drop_nulls("value")
        if frame.is_empty():
            return {"score": None}
        # One row per timestamp, one column per sensor.
        wide = frame.pivot(on="stream", index="time", values="value").sort("time").drop_nulls()
        cutoff = context["output_time"].timestamp() - 3600
        times = wide["time"].dt.epoch("s").to_numpy()
        values = wide.drop("time").to_numpy()
        train, test = values[times < cutoff], values[times >= cutoff]
        components = context["parameters"].get("components", 2)
        if len(train) <= values.shape[1] or len(test) == 0:
            return {"score": None}
        mean, std = train.mean(axis=0), train.std(axis=0)
        std[std == 0] = 1.0
        z_train, z_test = (train - mean) / std, (test - mean) / std
        _, _, vt = np.linalg.svd(z_train, full_matrices=False)
        basis = vt[:components]
        residual = z_test - (z_test @ basis.T) @ basis
        return {"score": float((residual ** 2).sum(axis=1).mean())}


buildings = aq.Query().entity(BUILDING, alias="building")
score = PCAScore(
    name=SCORE, for_each=buildings,
    inputs={"sensors": buildings.measurement(alias="sensor", data_source=SOURCE)},
    parameters={"components": 2},
    active_from=ACTIVE_FROM, active_until=ACTIVE_UNTIL,
)

transforms = [score]

"""A reader of the deployed PCA scores and a deliberately faulty sibling."""

import acquirium as aq
from declarations import ACTIVE_FROM, ACTIVE_UNTIL, SOURCE, PCAScore, buildings, score


class Twice(aq.Transform):
    """Make downstream repairs visible without changing their timestamps."""

    inputs = ("reading",)
    outputs = {"double": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        return {"double": 2 * inputs["reading"]["value"].first()}


class Broken(PCAScore):
    """Exercise failure isolation on a separate branch of the same sensors."""

    def calculate(self, inputs, context):
        raise ValueError("intentional workshop failure")


reader = Twice(name="twice", for_each=buildings, inputs={"reading": score.output("score")})
broken = Broken(name="broken", for_each=buildings,
                inputs={"sensors": buildings.measurement(alias="sensor", data_source=SOURCE)},
                active_from=ACTIVE_FROM, active_until=ACTIVE_UNTIL)

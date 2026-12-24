"""A hundred ramp samples per second make each bucket mean independently checkable."""
import acquirium as aq


class Average(aq.Transform):
    inputs = ("reading",)
    outputs = {"mean": aq.Output()}
    window = aq.FixedBucket("1s")

    def calculate(self, inputs, context):
        """Average a nonempty second of the benchmark ramp."""
        return {"mean": inputs["reading"]["value"].mean()}


average = Average(name="average", inputs={"reading": aq.Stream.from_source("work", "0")})

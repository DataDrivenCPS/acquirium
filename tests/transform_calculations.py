"""Calculation classes that tests can pin when their focus is the transform plan."""
import acquirium as aq


class Mean(aq.Transform):
    def calculate(self, inputs, context):
        (frame,) = inputs.values()
        return {"mean": frame["value"].mean()}


class Total(aq.Transform):
    def calculate(self, inputs, context):
        values = [value for frame in inputs.values() for value in frame["value"].drop_nulls()]
        return {"total": sum(values) if values else None}

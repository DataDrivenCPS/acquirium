"""Calculation classes that tests can pin when their focus is the app plan."""


class Mean:
    def calculate(self, inputs, context):
        (frame,) = inputs.values()
        return {"mean": frame["value"].mean()}


class Total:
    def calculate(self, inputs, context):
        values = [value for frame in inputs.values() for value in frame["value"].drop_nulls()]
        return {"total": sum(values) if values else None}

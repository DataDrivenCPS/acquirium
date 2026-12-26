"""Small file-backed calculations for comparing trials with real workers."""

import acquirium as aq


class Stats(aq.Transform):
    inputs = ("probe",)
    outputs = {"mean": aq.Output(), "label": aq.Output(value_kind="text")}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        return {"mean": inputs["probe"]["value"].mean(), "label": context["scope"]}


class Temperature(aq.CanonicalTransform):
    """Round already-converted measurements at the instrument resolution."""

    window = aq.FixedBucket("1d")

    def calculate(self, readings, context):
        return readings.select("time", readings["value"].round(4))


class Coverage(aq.Transform):
    """Daily summaries with independent clocks and optional output observations."""

    inputs = ("scale",)
    collection_inputs = ("temperatures",)
    outputs = {"mean": aq.Output(), "count": aq.Output(), "note": aq.Output(value_kind="text")}
    window = aq.Rolling(lookback="30d", step="1d", lookahead="1h")

    def calculate(self, inputs, context):
        scale = inputs["scale"]["value"]
        values = inputs["temperatures"]["value"]
        label = context["parameters"]["label"]
        if values.len() < 2 or scale.is_empty():
            return {"mean": None, "count": len(values), "note": None}
        return {
            "mean": values.mean() * scale[-1],
            "count": len(values),
            "note": f"{label} {context['scope']} {context['window_start']} {context['window_end']}",
        }


class Production(aq.Transform):
    """A sparse installed baseline with ports on different schedules."""

    inputs = ("probe",)
    outputs = {"n": aq.Output(), "t": aq.Output(value_kind="text"), "old": aq.Output(),
               "kind": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        hour = context["output_time"].hour
        value = inputs["probe"]["value"].item()
        return {"n": value if hour < 3 else None,
                "t": "OK" if hour in (1, 3) else None,
                "old": value if hour == 2 else None,
                "kind": 1 if hour == 0 else None}


class Recorded(aq.Transform):
    """Write a marker per invocation, including in worker processes."""

    inputs = ("probe",)
    outputs = {"value": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        with open(context["parameters"]["log"], "a") as calls:
            calls.write(context["scope"] + "\n")
        return {"value": 2 * inputs["probe"]["value"].item()}


class Clean(aq.CanonicalTransform):
    """Shift numeric samples and leave fault codes untouched."""

    window = aq.FixedBucket("1d")

    def calculate(self, readings, context):
        shift = context["parameters"].get("shift", 0)
        return readings.select("time", readings["value"] + shift, "text")


class HoldBuild(Stats):
    """Keep the second day in flight while a client reads the first."""

    def calculate(self, inputs, context):
        from pathlib import Path
        import time

        if context["output_time"].day == 5:
            gate = Path(context["parameters"]["gate"])
            gate.with_suffix(".started").touch()
            deadline = time.monotonic() + 30
            while not gate.exists():
                if time.monotonic() >= deadline:
                    raise TimeoutError("comparison did not release the build")
                time.sleep(0.02)
        return super().calculate(inputs, context)

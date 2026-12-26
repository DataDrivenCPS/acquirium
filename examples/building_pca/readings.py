"""Synthetic readings shared by the building example and the trial benchmark."""

from datetime import datetime, timezone

import numpy as np

SENSORS = ("supply-temp", "return-temp", "flow", "power")
STEP = 15 * 60 * 10**9
START = int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp()) * 10**9
END = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()) * 10**9
FAULT = int(datetime(2025, 10, 1, 12, tzinfo=timezone.utc).timestamp()) * 10**9


def readings(step=STEP):
    """Four sensors driven by one daily load cycle. From noon on 1 October
    2025 the power meter stops following the flow."""
    times = np.arange(START, END, step, dtype=np.int64)
    rng = np.random.default_rng(7)
    hours = (times // 3_600_000_000_000) % 24
    load = 0.5 + 0.4 * np.sin(2 * np.pi * (hours - 6) / 24) + 0.05 * rng.standard_normal(len(times))
    flow = 10 * load + 0.2 * rng.standard_normal(len(times))
    power = 3 * flow + 0.5 * rng.standard_normal(len(times))
    power[times >= FAULT] = power[times >= FAULT].mean() + 5 * rng.standard_normal(int((times >= FAULT).sum()))
    series = {"supply-temp": 7 + 0.3 * rng.standard_normal(len(times)),
              "return-temp": 7 + 5 * load + 0.3 * rng.standard_normal(len(times)),
              "flow": flow, "power": power}
    return times, series

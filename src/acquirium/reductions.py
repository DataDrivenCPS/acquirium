"""Reduce the readings of streams when they are read.

``Resample`` gives one value per bucket of readings. ``Align`` gives every
stream a value at the same grid times, so that streams can be compared row by
row. ``Changes`` keeps the readings where the value became another one. The
first two compute each value once, from the stored readings: nothing here
takes a value that was already averaged. In particular, a grid time with no
readings of its own is filled from the readings on either side of it, not from
the averages of the neighbouring buckets.

A transform with a ``FixedBucket`` window stores its results and keeps them up
to date. These reductions store nothing.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
import math

import polars as pl

from acquirium.internals.timestamps import time_ns
from acquirium.transform_spec import duration_ns

AGGREGATES = ("mean", "min", "max", "sum", "count", "first", "last", "median", "mode", "closest")
# The aggregates that make sense for words such as "Run" and "Standby".
TEXT_AGGREGATES = ("count", "first", "last", "mode", "closest")
LABELS = ("left", "center", "right")
FILLS = ("ffill", "interpolate")
# The most grid times one stream can be aligned to: a year of seconds is 32 million.
MAX_GRID_TIMES = 50_000_000
# Times are 64-bit nanoseconds, which span 584 years.
MAX_EVERY = "36500d"

_TS = pl.Datetime("ns", "UTC")


def _one_of(name, value, allowed):
    if value not in allowed:
        raise ValueError(f"{name} must be one of {', '.join(allowed)}, not {value!r}")


@dataclass(frozen=True)
class Resample:
    """One value per bucket of ``every``, reduced with ``agg``.

    Buckets start at ``origin + k * every`` (the Unix epoch by default) and are
    half-open: a reading on the edge between two belongs to the later one. A
    bucket with no readings has no row.

    ``label`` says which moment of its bucket a value is stamped with, and
    never changes the value: ``"left"`` is the start, ``"center"`` the middle and
    ``"right"`` the end. The mean of 00:00 to 01:00 is stamped 00:30 by default.
    """

    every: timedelta | str
    agg: str = "mean"
    origin: datetime | int | str = 0
    label: str = "center"

    def __post_init__(self):
        if self.every_ns <= 0 or self.every_ns % 1000:
            raise ValueError("every must be a positive duration of whole microseconds")
        if self.every_ns > duration_ns(MAX_EVERY, "every"):
            raise ValueError(f"every must be at most {MAX_EVERY}, not {self.every!r}")
        time_ns(self.origin)
        _one_of("label", self.label, LABELS)
        self._check_method()

    def _check_method(self):
        if self.agg == "interpolate":
            raise ValueError('agg="interpolate" gives values at grid times, not of buckets: use align')
        _one_of("agg", self.agg, AGGREGATES)

    @property
    def every_ns(self) -> int:
        return duration_ns(self.every, "every")

    @property
    def origin_ns(self) -> int:
        """The first ``origin + k * every`` from the epoch on, which stands for the same grid."""
        return time_ns(self.origin) % self.every_ns

    @property
    def label_ns(self) -> int:
        """How far after the start of its bucket a label lies."""
        return {"left": 0, "center": self.every_ns // 2, "right": self.every_ns}[self.label]

    @property
    def first_start_ns(self) -> int:
        """The start of one bucket; the others are whole steps away from it."""
        return self.origin_ns

    def check_text(self) -> None:
        """Raise unless this can reduce a stream of text."""
        if self.agg not in TEXT_AGGREGATES:
            raise ValueError(f"agg={self.agg!r} needs numbers; text allows {', '.join(TEXT_AGGREGATES)}")


@dataclass(frozen=True)
class Align(Resample):
    """A value for every stream at each grid time ``origin + k * every``.

    The value is the ``agg`` of the readings around the grid time.
    ``label="center"`` takes them from half a step before it to half a step
    after it, ``"left"`` from the step that starts there and ``"right"`` from the
    step that ends there, which never looks ahead.

    ``fill`` is for a grid time with no readings around it. ``None`` leaves it
    empty, ``"ffill"`` repeats the last reading up to it, ``"interpolate"`` takes
    the straight line between the last reading up to it and the first one after
    it, and a number is used as it is. Neither method reaches back before the
    first reading of a stream, and only ``"ffill"`` goes on after the last.

    ``agg="interpolate"`` takes that line at every grid time. It suits a stream
    with fewer readings than grid times.
    """

    fill: str | float | None = None

    def _check_method(self):
        _one_of("agg", self.agg, (*AGGREGATES, "interpolate"))
        if isinstance(self.fill, str):
            _one_of("fill", self.fill, FILLS)
            if self.agg in ("sum", "count"):
                # One reading is not comparable with the sum or the number of many.
                raise ValueError(f'agg={self.agg!r} cannot be filled from single readings: use a number or None')
        elif self.fill is not None and (
            isinstance(self.fill, bool) or not isinstance(self.fill, (int, float)) or not math.isfinite(self.fill)
        ):
            raise ValueError(f"fill must be a finite number, one of {', '.join(FILLS)}, or None, not {self.fill!r}")

    @property
    def first_start_ns(self) -> int:
        # The labels sit on the grid here, so the buckets move and not the labels.
        return self.origin_ns - self.label_ns

    def check_text(self) -> None:
        super().check_text()
        if self.fill not in (None, "ffill"):
            raise ValueError(f"fill={self.fill!r} needs numbers; text allows ffill or None")


@dataclass(frozen=True)
class Changes:
    """The readings whose value is not the one of the reading before.

    The first reading always counts, so the rows give the value of the stream at
    any later time up to its last reading. They do not show where readings are
    missing: a pump that ran before and after an outage did not change.
    """

    def check_text(self) -> None:
        """Text can change as numbers can."""


def reduce_streams(streams: Iterable[tuple[str, Iterable[pl.DataFrame]]],
                   how: Mapping[str, Resample | Changes]) -> dict[str, pl.DataFrame]:
    """Reduce each stream in ``how`` to a frame of ``ts`` and ``value``, oldest first.

    ``streams`` gives the name of a stream with its pages of ``ts`` (UTC
    nanoseconds) and ``value`` (numbers or text), the readings in time order and
    each time at most once. Where a page ends has no effect on the result. The
    pages of a stream are used up before the next stream is asked for. A stream
    that never comes has no readings. For ``Changes``, a stream that mixes
    numbers and text can have ``number`` and ``text`` in place of ``value``.

    ``Align`` gives all the streams the same times, from the first grid time
    that any of them has readings for to the last. Streams aligned together can
    differ in how a value is computed, but not in their grid.
    """
    grids = {(plan.every_ns, plan.origin_ns) if isinstance(plan, Align) else None for plan in how.values()}
    if len(grids) > 1:
        raise ValueError("streams that are aligned together must share every and origin")

    def reduce(pages, plan):
        return _changes(pages) if isinstance(plan, Changes) else _buckets(pages, plan)

    buckets = {name: reduce(pages, how[name]) for name, pages in streams}
    buckets = {name: buckets[name] if name in buckets else reduce((), plan) for name, plan in how.items()}
    found = [frame["label"] for frame in buckets.values() if frame.height]
    if found and None not in grids:
        ((every, _),) = grids
        first, last = min(labels[0] for labels in found), max(labels[-1] for labels in found)
        count = (last - first) // every + 1
        if count > MAX_GRID_TIMES:
            raise ValueError(f"every={next(iter(how.values())).every!r} gives {count:,} grid times over this "
                             f"range, more than {MAX_GRID_TIMES:,}: use a longer one or a shorter range")
        grid = pl.DataFrame({"label": pl.int_range(first, last + 1, every, eager=True)})
        buckets = {name: _on_grid(grid, frame, how[name]) for name, frame in buckets.items()}
    return {
        name: frame.select(pl.col("label").cast(_TS).alias("ts"), *_values(frame)) for name, frame in buckets.items()
    }


def _values(frame: pl.DataFrame) -> list[str]:
    """The columns that hold the readings: ``value``, or ``number`` and ``text``."""
    return [name for name in ("value", "number", "text") if name in frame.columns]


def _changes(pages: Iterable[pl.DataFrame]) -> pl.DataFrame:
    """The readings that differ from the one before, with their time as ``label``."""
    kept: list[pl.DataFrame] = []
    last = None  # the last reading of the pages so far, which the next one is compared with
    for page in pages:
        rows = page.select(pl.col("ts").cast(_TS).cast(pl.Int64).alias("label"), *_values(page))
        compared = rows if last is None else pl.concat([last, rows])
        # The first row has nothing before it and always stays.
        changed = compared.filter(
            pl.any_horizontal(pl.col(name).ne_missing(pl.col(name).shift(1)) for name in _values(rows)))
        kept.append(changed if last is None else changed.slice(1))
        if rows.height:
            last = rows.tail(1)
    return pl.concat(kept) if kept else pl.DataFrame(schema={"label": pl.Int64, "value": pl.Float64})


def _buckets(pages: Iterable[pl.DataFrame], how: Resample) -> pl.DataFrame:
    """One row per bucket with readings: its ``label``, its ``value`` and, for
    ``Align``, the readings that the grid times around it are filled from.

    The readings of a bucket are kept until a later one arrives, so that every
    aggregate sees all of them, and memory follows the size of a bucket and
    not of the stream.
    """
    every, start = how.every_ns, how.first_start_ns
    done: list[pl.DataFrame] = []
    waiting: list[pl.DataFrame] = []  # the readings of the bucket that is still open

    def reduce(rows: pl.DataFrame) -> pl.DataFrame:
        label = (pl.col("time") - start) // every * every + start + how.label_ns
        return rows.with_columns(label=label).group_by("label", maintain_order=True).agg(**_columns(how))

    empty = pl.DataFrame(schema={"time": pl.Int64, "value": pl.Float64})
    for page in pages:
        rows = page.select(pl.col("ts").cast(_TS).cast(pl.Int64).alias("time"), "value")
        if rows.is_empty():
            empty = rows  # the page of an empty stream still says whether its values are text
            continue
        open_start = (rows["time"][-1] - start) // every * every + start
        closed = rows["time"].search_sorted(open_start)
        if closed:
            done.append(reduce(pl.concat([*waiting, rows.head(closed)])))
            waiting = []
        elif waiting and waiting[-1]["time"][-1] < open_start:
            # The whole page is in a later bucket than the readings kept so far.
            done.append(reduce(pl.concat(waiting)))
            waiting = []
        waiting.append(rows.slice(closed))
    done.append(reduce(pl.concat(waiting) if waiting else empty))
    return pl.concat(done)


def _columns(how: Resample) -> dict[str, pl.Expr]:
    """What to compute for each bucket."""
    time, value, label = pl.col("time"), pl.col("value"), pl.col("label")
    before, after = time <= label, time >= label
    if how.agg == "interpolate":
        columns = {"value": pl.lit(None, dtype=pl.Float64)}
    elif how.agg == "count":
        columns = {"value": value.count().cast(pl.Float64)}
    elif how.agg == "mode":
        columns = {"value": value.mode().sort().first()}  # of several, the smallest
    elif how.agg == "closest":
        columns = {"value": value.sort_by((time - label).abs(), time).first()}  # of two, the earlier
    else:
        columns = {"value": getattr(value, how.agg)()}
    if isinstance(how, Align):
        columns |= {"first_time": time.first(), "first_value": value.first(),
                    "last_time": time.last(), "last_value": value.last()}
        if how.agg == "interpolate":
            # The readings of this bucket on either side of its own grid time.
            columns |= {"before_time": time.filter(before).last(), "before_value": value.filter(before).last(),
                        "after_time": time.filter(after).first(), "after_value": value.filter(after).first()}
    return columns


def _on_grid(grid: pl.DataFrame, buckets: pl.DataFrame, how: Align) -> pl.DataFrame:
    """The value of one stream at every grid time."""
    rows = grid.join(buckets, on="label", how="left", maintain_order="left")
    if how.fill is None and how.agg != "interpolate":
        return rows

    def nearest(side: str, edge: str, field: str) -> pl.Expr:
        """The reading before or after each grid time: of its own bucket where
        that was kept, else the nearest edge of the buckets on that side."""
        edges = pl.col(f"{edge}_{field}")
        beyond = edges.forward_fill().shift(1) if side == "before" else edges.backward_fill().shift(-1)
        own = f"{side}_{field}"
        return pl.coalesce(own, beyond) if own in rows.columns else beyond

    before_time, before = nearest("before", "last", "time"), nearest("before", "last", "value")
    after_time, after = nearest("after", "first", "time"), nearest("after", "first", "value")
    # With label="right" a reading at the grid time itself is in the bucket after it.
    # It is still the last reading up to that time, whether or not there is an earlier one.
    now = after_time == pl.col("label")
    before_time = pl.when(now).then(after_time).otherwise(before_time)
    before = pl.when(now).then(after).otherwise(before)

    def line() -> pl.Expr:
        way = (pl.col("label") - before_time) / (after_time - before_time)
        return pl.when(before_time == after_time).then(before).otherwise(before + (after - before) * way)

    value = line() if how.agg == "interpolate" else pl.col("value")
    if how.fill == "interpolate":
        fill = line()
    elif how.fill == "ffill":
        fill = before
    else:
        fill = pl.lit(how.fill, dtype=pl.Float64)
    return rows.with_columns(value=pl.coalesce(value, fill))

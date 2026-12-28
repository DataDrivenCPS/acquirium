"""Evaluate independent windows locally, from frames or a snapshot response.

All Acquirium inputs drive and have the same span. That lets us find the
next existing window from the next observation alone. Pages cover disjoint
time intervals. Keep those that intersect the current read, and index once
per page so a long look-back needs neither repeated reads nor repeated sorts.
The worker adapter owns conversion, user calls and output normalization.
"""

from __future__ import annotations

from bisect import bisect_left
from collections import deque
from collections.abc import Mapping
from copy import deepcopy
import json
import math
import warnings

import polars as pl

from acquirium import functions
from acquirium.declarations import CanonicalTransform
from acquirium.internals.atomic_file import canonical_json
from acquirium.internals.ranges import merged_ranges, ranges_ns
from acquirium.internals.timestamps import iso_from_ns
from acquirium.transform_spec import WindowShape, is_simple_name
from acquirium.transforms import CANONICAL_INPUT, CANONICAL_PORT, _json_parameters, _ports, _roles

# Escapement reserves the two extremes for unbounded intervals.
_FIRST = -(2**63) + 1
_END = 2**63 - 1
_SCHEMA = {**functions.SCHEMA, "time": pl.Datetime("ns", "UTC")}


def selection(ranges, active_from=None, active_until=None):
    """Intersect merged anchor ranges with activity, leaving gaps intact."""
    low = _FIRST if active_from is None else max(_FIRST, active_from)
    high = _END if active_until is None else min(_END, active_until)
    result = []
    for start, end in merged_ranges(ranges_ns(ranges)) or [(None, None)]:
        start = low if start is None else max(start, low)
        end = high if end is None else min(end, high)
        if start < end:
            result.append((start, end))
    return result


class _Page:
    """A nonempty time slice indexed by observation time and by role and stream."""

    def __init__(self, rows):
        self.times = rows["time"].to_physical().unique().sort().to_numpy()
        self.groups = []
        for key, group in rows.partition_by("role", "stream", as_dict=True).items():
            # Both ingest and snapshot reads put each stream in time order.
            self.groups.append((key, group["time"].to_physical().to_numpy(), group))

    def slices(self, start, end):
        """Yield just the readings inside [start, end) without copying earlier pages."""
        for key, times, group in self.groups:
            left, right = bisect_left(times, start), bisect_left(times, end)
            if left < right:
                yield key, group.slice(left, right - left)


def _windows(shape, ranges, batches):
    """Yield existing windows in order, holding only current context and read-ahead.

    See Escapement docs/windows.md, "Existence". The first observation at
    or after the left edge either drives this window or tells us how far to
    jump across a gap. No stepping through empty years on a fine grid.
    """
    source = (_Page(batch) for batch in batches if batch.height)
    pages = deque()
    # A point reads through the look-ahead endpoint, a bucket stops one
    # nanosecond before its exclusive end.
    right = shape.width - 1 + shape.after
    for start, end in ranges:
        anchor = shape.align(start)
        while anchor < end:
            left = max(_FIRST, anchor - shape.before)
            while pages and pages[0].times[-1] < left:
                pages.popleft()
            if not pages:
                page = next(source, None)
                if page is None:
                    return
                pages.append(page)
                continue
            times = pages[0].times
            first = int(times[bisect_left(times, left)])
            if first > anchor + right:
                # Jump to the first window whose right edge can reach this reading.
                anchor = shape.align(first - right)
                continue
            stop = min(_END, anchor + right + 1)
            while pages[-1].times[-1] < stop - 1:
                page = next(source, None)
                if page is None:
                    break
                pages.append(page)
            # The worker orders by role, stream and time. Stable ordering
            # keeps slices of the same stream in page order across a seam.
            parts = [part for page in pages for part in page.slices(left, stop)]
            parts.sort(key=lambda pair: pair[0])
            # Like the worker's pl.from_arrow, give calculate contiguous
            # columns. Chunk boundaries can alter floating-point reductions
            # and would turn an unchanged mean into a comparison difference.
            yield anchor, pl.concat([frame for _, frame in parts], rechunk=True)
            del parts
            anchor += shape.step or 1


def _collect(port, frame, start, end, rows):
    """Apply the engine's final row checks and detach results from input buffers.

    In particular a bucket returning a one-row slice must not keep the
    whole input page alive. Keep times as integers through assembly, since
    Python datetimes would truncate sub-microsecond bucket readings.
    """
    times = frame["time"].dt.epoch("ns").to_list()
    if len(times) != len(set(times)):
        raise ValueError(f"port {port!r}: two rows at one time")
    for time, value, text in zip(times, frame["value"], frame["text"]):
        if not start <= time < end:
            raise ValueError(f"port {port!r}: time {time} is outside the window body")
        if value is not None and not math.isfinite(value):
            raise ValueError(f"port {port!r}: {value} is not finite")
        rows.append((time, value, text))


def _evaluate(cls, name, scope, parameters, ranges, ports, roles, bindings, batches):
    """Run the worker's single-window call, stopping at the first failure."""
    shape = WindowShape.of(cls.window)
    call = functions.calculation(cls, cls.window.to_dict(), ports, roles)
    rows = {port: [] for port in ports}
    for anchor, frame in _windows(shape, ranges, batches):
        end = min(_END, anchor + shape.width)
        try:
            result = call(frame, {
                "instance": scope, "parameters": deepcopy(parameters), "inputs": bindings,
                "anchor_ns": anchor, "body_ns": (anchor, end),
            })
            for port in result:
                _collect(port, result[port], anchor, end, rows[port])
            # A bucket result can be a slice of frame. Release both before
            # assembling another window, even across a long gap.
            del frame, result
        except Exception as error:
            error.add_note(
                f"Transform {name!r}, scope {scope!r}, window {iso_from_ns(anchor)} UTC. "
                f"Rerun with ranges=[({anchor}, {anchor + 1})]."
            )
            raise
    return {port: pl.DataFrame(values, schema=_SCHEMA, orient="row").sort("time")
            for port, values in rows.items()}


def _parameters(parameters):
    """Use deployment's JSON types without retaining references to caller data."""
    if parameters is None:
        return {}
    return json.loads(canonical_json(_json_parameters(parameters, "parameters")))


def _check_scope(scope):
    """Reject a scope list even if it contains just one identifier."""
    if scope is not None and (not isinstance(scope, str) or not scope):
        raise ValueError("simulate one scope at a time, passing scope as a nonempty string")


def _independent(cls):
    """Reject stateful calculations before fetching any inputs."""
    if issubclass(cls, CanonicalTransform):
        cls._check_calculation()
    elif cls._sequential():
        raise ValueError("cannot simulate sequential transforms: use an independent calculate without previous")


def offline(cls, inputs, scope, parameters, ranges):
    """Run a class directly. No source capture, query resolution or client."""
    from acquirium.Client.simulation_inputs import local_readings

    name = cls.__name__
    if issubclass(cls, CanonicalTransform):
        if not isinstance(inputs, Mapping) or set(inputs) != {CANONICAL_INPUT}:
            raise ValueError("canonical inputs must bind just 'measurement'")
        collections, ports = (), {CANONICAL_PORT: None}
    else:
        cls._check_inputs(name, inputs)
        collections, ports = cls.collection_inputs, _ports(cls.outputs)
    _independent(cls)
    _check_scope(scope)
    ranges = selection(ranges)
    parameters = _parameters(parameters)
    roles = {label: {"collection": label in collections, "aliases": []} for label in inputs}
    rows = local_readings(inputs, collections)
    return _evaluate(cls, name, scope or name, parameters, ranges, ports, roles, [], [rows])


def proposal_for(client, transform, *, simulate=False):
    """Bind query vocabulary as for preview, leaving the calculation on the client."""
    from acquirium.declarations import Transform, bind_queries
    from acquirium.transforms import BindingSpec

    if not isinstance(transform, (Transform, CanonicalTransform)):
        raise TypeError("pass a local transform instance with input bindings. "
                        "For local frames use MyTransform.simulate(inputs=...).")
    # Discovering scopes is valid for sequential transforms. For a trial,
    # reject them before a vocabulary lookup can start an HTTP request.
    if simulate:
        _independent(type(transform))
    bound = bind_queries(transform, client)
    return BindingSpec(**bound._binding_fields())


def _section(reader):
    """Read through the empty batch that marks a complete response section."""
    for batch in reader:
        if not batch.num_rows:
            return
        yield pl.from_arrow(batch)
    raise RuntimeError("incomplete simulation response")


def _inputs(reader, bindings):
    """Restore worker role tags, including a stream used by several roles."""
    roles = pl.DataFrame(bindings).select("stream", "role")
    for page in _section(reader):
        yield page.join(roles, on="stream", maintain_order="left")


def _warn_incomplete(baseline):
    """Name the first unbuilt anchor when one is known, without losing precision."""
    if "incomplete_from" not in baseline:
        return
    frontier = baseline["incomplete_from"]
    when = "for the entire selected period"
    if frontier is not None:
        stamp = iso_from_ns(frontier).removesuffix("+00:00").replace("T", " ")
        stamp = stamp.rstrip("0").rstrip(".").removesuffix(":00")
        when = f"from {stamp} UTC onward"
    warnings.warn(f"Stored results for {baseline['name']} may be incomplete {when}.", stacklevel=4)


def _values(name, numbers, texts, kind):
    """Keep the natural column type, including both kinds on a replacement port."""
    if numbers.null_count() == len(numbers) and (kind == "text" or texts.null_count() < len(texts)):
        return texts.rename(name)
    if texts.null_count() == len(texts):
        return numbers.rename(name)
    # Only a canonical port can mix fault text and numbers. Casting to
    # String would conflate a number and text with the same spelling.
    return pl.Series(name, [t if n is None else n for n, t in zip(numbers, texts)], dtype=pl.Object)


def _compare(reader, baseline, results, ports):
    """Align each port separately, comparing tagged values exactly as Escapement does."""
    pages = list(_section(reader))
    by_stream = pl.concat(pages).partition_by("stream", as_dict=True, include_key=False) if pages else {}
    del pages
    compared = {}
    empty = pl.DataFrame(schema=_SCHEMA)
    # Keep ports and timestamps from both sides so additions and removals survive.
    for port in sorted(results.keys() | baseline["outputs"].keys()):
        stream = baseline["outputs"].get(port)
        stored = by_stream.pop((stream,), empty).select("time", "value", "text")
        trial = results.get(port, empty)
        both = stored.join(trial, on="time", how="full", coalesce=True, suffix="_new").sort("time")
        old, new = pl.col("value"), pl.col("value_new")
        text, new_text = pl.col("text"), pl.col("text_new")
        # A missing row has neither kind. Equality is exact for finite
        # doubles (including signed zero) and byte-for-byte for strings.
        status = (
            pl.when(old.is_null() & text.is_null()).then(pl.lit("added"))
            .when(new.is_null() & new_text.is_null()).then(pl.lit("removed"))
            .when(old.eq_missing(new) & text.eq_missing(new_text)).then(pl.lit("unchanged"))
            .otherwise(pl.lit("changed"))
        )
        before = baseline["ports"].get(port, ports.get(port))
        after = ports.get(port, before)
        compared[port] = both.select(
            "time", _values("stored", both["value"], both["text"], before),
            _values("simulated", both["value_new"], both["text_new"], after),
            (new - old).alias("difference"), status.alias("status"),
        )
    return compared


def stored(client, transform, scope, parameters, ranges, compare):
    """Read a single snapshot and invoke only the local class on its rows."""
    _check_scope(scope)
    parameters = _parameters(parameters)
    ranges = ranges_ns(ranges)
    proposal = proposal_for(client, transform, simulate=True)
    cls = type(transform)
    if compare is True:
        baseline = proposal.name
    elif compare is False:
        baseline = None
    elif is_simple_name(compare):
        baseline = compare
    else:
        raise ValueError("compare must be True, False or the name of an installed transform")
    ports = _ports(proposal.outputs)
    with client._simulation(proposal.to_dict(), scope, ranges, baseline) as reader:
        info = json.loads(reader.schema.metadata[b"simulation"])
        reader.read_next_batch()  # Header, including when no windows exist.
        if baseline is not None:
            _warn_incomplete(info["baseline"])
        # Run the proposed class here so trial code never executes on the server.
        inputs = _inputs(reader, info["bindings"])
        results = _evaluate(
            cls, proposal.name, info["scope"], {**info["parameters"], **parameters},
            info["ranges"], ports, _roles(proposal), info["bindings"], inputs,
        )
        # An empty final span or a gap may leave the last page unread.
        for _ in inputs:
            pass
        if baseline is not None:
            return _compare(reader, info["baseline"], results, ports)
        return results

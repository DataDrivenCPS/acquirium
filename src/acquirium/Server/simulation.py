"""Resolve a local proposal and stream reads for it at one published epoch.

There is no server-side calculation or trial handle. A single Arrow response
owns the snapshot. Schema metadata describes the resolved call. Input batches
cover successive, disjoint time spans, never splitting a timestamp. This lets
the client finish a window as soon as it has read through its right edge.
"""

import json

import pyarrow as pa

from acquirium.internals.ranges import merged_ranges
from acquirium.simulation import _END, _FIRST, selection
from acquirium.transform_spec import WindowShape
from acquirium.transforms import BindingSpec, _declared, _ports, _warnings


def scopes(transforms, transform, ready_only):
    """Read the installed compile report or resolve a proposal with the same compiler."""
    if isinstance(transform, str):
        plan = transforms.core.engine.snapshot().plan()
        template = next((row for row in plan["templates"] if row["id"] == transform), None)
        if template is None:
            raise LookupError(f"unknown installed transform {transform!r}")
        instances = template["annotations"]["report"]["instances"]
    else:
        instances = transforms.trial_bindings(BindingSpec.from_dict(transform))[-1]
    return [item["scope"] for item in instances if not ready_only or item["status"] == "ready"]


def _scope(name, instances, scope):
    """Only a unique scope can be implicit, even if just one of several is ready."""
    by_scope = {item["scope"]: item for item in instances}
    if not by_scope:
        raise LookupError(f"transform {name!r} has no scopes matching its selection")
    if scope is None:
        if len(by_scope) > 1:
            examples = ", ".join(f"scope={key!r}" for key in list(by_scope)[:3])
            raise ValueError(f"transform {name!r} has several scopes, choose one with {examples}. "
                             "Use client.scopes(transform) to list them.")
        scope, = by_scope
    if scope not in by_scope:
        raise LookupError(f"transform {name!r} has no scope {scope!r}, check client.scopes(transform)")
    item = by_scope[scope]
    if item["status"] != "ready":
        reasons = ", ".join(_warnings({"instances": [item]}))
        raise ValueError(f"transform {name!r} has {item['status']} inputs: {reasons}")
    return scope


def _spans(shape, ranges, *, inputs):
    """Cover whole bodies and, for inputs, margins. Merge shared history once."""
    spans = []
    for start, end in ranges:
        first = shape.align(start)
        if first >= end:
            continue
        # The end is exclusive even when it falls exactly on the grid.
        last = shape.align(end) - (shape.step or 1)
        lo = first - (shape.before if inputs else 0)
        hi = last + shape.width + (shape.after if inputs else 0)
        spans.append((max(_FIRST, lo), min(_END, hi)))
    return merged_ranges(spans)


def _pages(snapshot, streams, start, end, size, shape):
    """Partition a stream-ordered read into bounded time slices.

    Extents give an exact count at this snapshot. Bisect the occupied span
    of an oversized slice so long empty gaps don't generate empty requests.
    A single timestamp is indivisible, even with more streams than size.
    """
    try:
        extents = snapshot.extent(streams, start=start, end=end)
        if not extents:
            return
        first = min(row["first"] for row in extents)
        last = max(row["last"] for row in extents)
        if first < last and sum(row["count"] for row in extents) > size:
            middle = (first + last) // 2 + 1
            yield from _pages(snapshot, streams, first, middle, size, shape)
            yield from _pages(snapshot, streams, middle, last + 1, size, shape)
            return
        # Read the bound physical streams, retaining numeric and text rows.
        # A default query read could fall back to an earlier canonical stage
        # and discard a fault code on a numeric stream.
        with pa.RecordBatchReader.from_stream(snapshot.read(streams, start=first, end=last + 1)) as reader:
            data = reader.read_all()
    finally:
        # A failed or cancelled stream can leave a traceback in the server log.
        del snapshot
    width = shape.before + shape.width + shape.after
    if shape.step is not None and width < shape.step:
        # A short read on a sparse grid leaves gaps even within a requested
        # period. Filter those rows before transfer. Reduce modulo the step
        # before subtracting the origin to avoid overflowing Int64.
        ticks = data["time"].cast(pa.int64()).to_numpy()
        offset = (shape.origin - shape.before) % shape.step
        data = data.filter(((ticks % shape.step - offset) % shape.step) < width)
        if not data.num_rows:
            return
    yield pa.RecordBatch.from_arrays([
        data["stream"].cast(pa.string()).combine_chunks(),
        data["time"].cast(pa.timestamp("ns", "UTC")).combine_chunks(),
        data["number"].combine_chunks(), data["text"].cast(pa.string()).combine_chunks(),
    ], schema=_SCHEMA)


_SCHEMA = pa.schema([("stream", pa.string()), ("time", pa.timestamp("ns", "UTC")),
                     ("value", pa.float64()), ("text", pa.string())])


def _baseline(installed, name, scope):
    """Match an installed instance, never a guessed output URI or another scope."""
    template = next((row for row in installed["templates"] if row["id"] == name), None)
    if template is None:
        raise LookupError(f"comparison baseline {name!r} is not installed")
    instance = next((row for row in installed["instances"]
                     if row["template"] == name and row["key"] == scope), None)
    if instance is None:
        raise LookupError(f"comparison baseline {name!r} has no installed instance for scope {scope!r}")
    definition = _declared(template)
    shape = WindowShape.of(definition.window)
    outputs = instance["outputs"]
    return {"name": name, "outputs": outputs, "ports": _ports(definition.outputs)}, instance, shape


def _freshness(baseline, instance, shape, selected, behind):
    """Warn only for incomplete anchors of this instance in the requested ranges."""
    if behind is not None:
        frontier = behind["frontier"]
        for lo, hi in selected:
            start = max(lo, instance.get("active_from", lo))
            end = min(hi, instance.get("active_until", hi))
            if frontier is not None:
                start = max(start, frontier)
            if shape.align(start) < end:
                baseline["incomplete_from"] = frontier
                break


def batches(transforms, transform, scope, ranges, size, baseline=None):
    """Validate and pin before HTTP headers. The response closes the generator."""
    proposal = BindingSpec.from_dict(transform)
    # Keep inputs and stored results on one snapshot across every page.
    snapshot, installed, plan, instances = transforms.trial_bindings(proposal)
    try:
        name = proposal.name
        scope = _scope(name, instances, scope)
        instance = next(row for row in plan["instances"] if row["template"] == name and row["key"] == scope)
        bindings = [{key: row[key] for key in ("role", "stream", "context")}
                    for row in plan["bindings"] if row["template"] == name and row["instance"] == scope]
        selected = selection(ranges, *proposal.active(scope))
        info = {"epoch": snapshot.epoch, "scope": scope, "parameters": instance["parameters"],
                "bindings": bindings, "ranges": selected}
        if baseline is not None:
            stored, previous, stored_shape = _baseline(installed, baseline, scope)
            # Every port of the installed instance shares the same frontier.
            stream = next(iter(stored["outputs"].values()))
            _freshness(stored, previous, stored_shape, selected, snapshot.describe([stream])[0]["behind"])
            info["baseline"] = stored
        shape = WindowShape.of(proposal.window)
        streams = sorted({row["stream"] for row in bindings})
    except BaseException:
        # Before returning the generator there is no HTTP close callback.
        # Release the pin now, even if the framework retains the error.
        del snapshot
        raise

    def pages():
        """Empty batches delimit sections, including an empty selection."""
        nonlocal snapshot
        try:
            header = _SCHEMA.with_metadata({"simulation": json.dumps(info)})
            yield pa.RecordBatch.from_pylist([], schema=header)
            for start, end in _spans(shape, selected, inputs=True):
                yield from _pages(snapshot, streams, start, end, size, shape)
            yield pa.RecordBatch.from_pylist([], schema=_SCHEMA)
            if baseline is not None:
                # Each installed bucket owns all of its result times, even
                # past the end of an anchor range. Never read its margins.
                outputs = list(info["baseline"]["outputs"].values())
                for start, end in _spans(stored_shape, selected, inputs=False):
                    yield from _pages(snapshot, outputs, start, end, size, stored_shape)
                yield pa.RecordBatch.from_pylist([], schema=_SCHEMA)
        finally:
            del snapshot

    return pages()

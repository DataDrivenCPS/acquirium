"""Half-open anchor selections shared by recomputation and simulation."""

from acquirium.internals.timestamps import time_ns


def select_ranges(ranges, start, end):
    """Keep the common single interval and disjoint ranges mutually exclusive."""
    if start is None and end is None:
        return ranges
    if ranges is not None:
        raise ValueError("use start and end or ranges, not both")
    return [(start, end)]


def ranges_ns(ranges) -> list[tuple[int | None, int | None]] | None:
    """Parse each pair before merging so a wider range cannot hide a bad one."""
    if ranges is None:
        return None
    pairs = []
    for item in ranges:
        if not isinstance(item, (tuple, list)) or len(item) != 2:
            raise ValueError("each range is a (start, end) pair")
        start, end = map(time_ns, item)
        if start is not None and end is not None and start >= end:
            raise ValueError("each range must end after its start")
        pairs.append((start, end))
    if not pairs:
        raise ValueError("no ranges were given: leave ranges out to select all history")
    return pairs


def merged_ranges(pairs):
    """Sort and merge touching or overlapping pairs. None means all history."""
    if pairs is None:
        return None
    low, high = float("-inf"), float("inf")
    spans = sorted((low if a is None else a, high if b is None else b) for a, b in pairs)
    merged = []
    for a, b in spans:
        if merged and a <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], b)
        else:
            merged.append([a, b])
    if merged == [[low, high]]:
        return None
    return [[None if a == low else a, None if b == high else b] for a, b in merged]

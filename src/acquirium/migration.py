"""Copy registered raw readings into the destination release using the current storage format.

By default, migration checks all registrations and populated streams before submitting
writes. The copy verifies retained chunks and uses the preflight's gap
ranges to avoid rereading history that already matches.

A conflict is a timestamp where the destination already holds a different
reading than the source server. The ``on_conflict`` policy decides what
happens to it. ``fail``, the default, stops the run in the global preflight
before anything is written. ``keep`` leaves the destination reading and
``overwrite`` replaces it with the source one. Under either of those a
conflict cannot stop the run, so the global preflight is skipped for real
copies. Each stream instead compares itself as its copy begins, and
copying starts without waiting for every other stream to be checked.

Every step can be repeated. The survey and preflight only read, stream
registration checks what the destination already holds, and copies write
only readings the destination lacks, or under ``overwrite`` holds
differently. ``retries`` repeats a step that lost
its connection or met a server that may recover, so one dropped request
does not end a long run. A repeated copy compares its stream again first,
because the failed attempt may have published some of its readings.
The destination keeps unsealed source spans native until verification
finishes. An interrupted copy leaves that deferral available on retry.
"""

from collections.abc import Callable, Collection, Iterable, Iterator
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass, field
from itertools import islice
from threading import Lock, local
from time import monotonic, sleep

import polars as pl
from requests import ConnectionError as RequestConnectionError, HTTPError, Timeout
from requests.exceptions import ChunkedEncodingError
from urllib3.exceptions import HTTPError as TransportError

from acquirium.Client.client import AcquiriumClient
from acquirium.Storage.graph_registry import DERIVED_SOURCE_PREFIX, EXPERIMENT_SOURCE_PREFIX
from acquirium.internals.models import MAX_REQUEST_ROWS, compute_stream_uri


_STREAMS = """
PREFIX acq: <urn:acquirium#>
PREFIX ref: <https://brickschema.org/schema/Brick/ref#>
PREFIX qudt: <http://qudt.org/schema/qudt/>
SELECT DISTINCT ?uri ?source_id ?stream_name ?property_uri ?value_kind ?unit ?quantity_kind
WHERE {
    ?uri acq:sourceId ?source_id ; acq:refName ?stream_name .
    OPTIONAL { ?uri acq:valueKind ?value_kind . }
    OPTIONAL { ?uri qudt:hasUnit ?ref_unit . }
    OPTIONAL {
        ?property_uri ref:hasExternalReference ?uri .
        OPTIONAL { ?property_uri qudt:hasUnit ?point_unit . }
        OPTIONAL { ?property_uri qudt:hasQuantityKind ?quantity_kind . }
    }
    BIND(COALESCE(?ref_unit, ?point_unit) AS ?unit)
}
ORDER BY ?uri
"""
CONFLICT_POLICIES = ("fail", "keep", "overwrite")
_MAX_WINDOWS = 8
# Answers from a proxy or from a server that is restarting or full. The
# client already resends 503s for writes; reads and checks surface them here.
_TRANSIENT_STATUS = frozenset({502, 503, 504})
# The first retry waits this long, doubling up to the cap.
_RETRY_DELAY_S = 1.0
_MAX_RETRY_DELAY_S = 30.0
# Full-stream Arrow reads of multi-million-row histories can exceed the
# client's 60s default read timeout while a loaded server prepares or streams batches.
_READ_TIMEOUT_S = 300.0


def _quiet(_message: str) -> None:
    pass


def _transient(error: BaseException) -> bool:
    """Whether a later attempt might succeed where ``error`` failed.

    Lost connections, timeouts, and 502/503/504 answers qualify. Conflicts,
    changed counts, and other ``ValueError`` or ``RuntimeError`` failures
    describe the data, so repeating the step would only repeat them.
    Arrow reads consume the response body directly inside C++ code, so a
    connection drop or read timeout can surface as a urllib3 error or as an
    outer error wrapping it via ``__cause__`` or ``__context__``.
    """
    seen: set[int] = set()
    stack: list[BaseException] = [error]
    while stack:
        current = stack.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, HTTPError):
            if current.response is not None and current.response.status_code in _TRANSIENT_STATUS:
                return True
        elif isinstance(current, (
            RequestConnectionError, Timeout, ChunkedEncodingError, TransportError, ConnectionError, TimeoutError,
        )):
            return True
        if current.__cause__ is not None:
            stack.append(current.__cause__)
        if current.__context__ is not None and not current.__suppress_context__:
            stack.append(current.__context__)
    return False


def _retrying(call: Callable[[], object], *, retries: int, label: str, log: Callable[[str], None]):
    """Return ``call()``, repeating it up to ``retries`` times after transient errors.

    The last error, and any error that is not transient, propagates.
    ``call`` must be safe to repeat after it fails partway.
    """
    for attempt in range(retries + 1):
        try:
            return call()
        except Exception as error:
            if attempt == retries or not _transient(error):
                raise
            delay = min(_MAX_RETRY_DELAY_S, _RETRY_DELAY_S * 2**attempt)
            log(f"{label} failed: {error}. Retrying in {delay:g}s ({attempt + 1}/{retries})")
            sleep(delay)


@contextmanager
def _stream_pool(source: AcquiriumClient, target: AcquiriumClient, workers: int):
    """Run stream tasks with one source and destination session per worker.

    Keep at most one outstanding task per worker. If a task fails, the pool
    stops submitting work and waits for its active tasks before closing their
    connections.
    """
    if workers == 1:
        yield lambda items, task: (task(source, target, item) for item in items)
        return

    connections = local()
    setup_lock = Lock()
    with ExitStack() as sessions:
        def connect():
            with setup_lock:
                clients = []
                for client in (source, target):
                    connection = client._new_connection()
                    sessions.callback(connection._http.close)
                    clients.append(connection)
                connections.clients = clients

        with ThreadPoolExecutor(max_workers=workers, initializer=connect) as pool:
            def run(items: Iterable, task: Callable):
                def work(item):
                    return task(*connections.clients, item)

                remaining = iter(items)
                pending = {pool.submit(work, item) for item in islice(remaining, workers)}
                while pending:
                    done, pending = wait(pending, return_when=FIRST_COMPLETED)
                    results = [future.result() for future in done]
                    yield from results
                    pending.update(pool.submit(work, item) for item in islice(remaining, len(done)))
            yield run


@contextmanager
def _progress(log: Callable[[str], None], label: str) -> Iterator[Callable[[int], None]]:
    """Report the start, periodic reading counts, and successful finish of a phase."""
    log(f"{label}...")
    started = last_report = monotonic()
    readings = 0

    def update(count: int) -> None:
        nonlocal readings, last_report
        readings = count
        now = monotonic()
        if now - last_report >= 5:
            log(f"  {label} ({readings:,} processed, {now - started:.1f}s elapsed)")
            last_report = now

    yield update
    log(f"{label} done ({readings:,} processed in {monotonic() - started:.1f}s)")


@dataclass(frozen=True)
class _Window:
    """A closed UTC nanosecond range and its expected number of source readings."""

    start: int
    end: int
    rows: int

    def bounds(self) -> dict[str, int | None]:
        """Convert the closed window to the typed API's half-open range."""
        return {"start_ns": self.start, "end_ns": self.end + 1 if self.end < 2**63 - 1 else None}


@dataclass(frozen=True)
class _Slice:
    """One timestamp-aligned stretch of a stream comparison.

    ``expected`` holds the final readings, including kept destination values. ``writes``
    holds the source readings the destination still needs: the missing
    ones, plus the conflicting ones under ``overwrite``. ``conflicts``
    counts readings whose destination value differs, whether or not
    ``writes`` includes them.
    """

    expected: pl.DataFrame
    writes: pl.DataFrame
    conflicts: int


@dataclass(frozen=True)
class _Inspection:
    """Preflight counts and the ranges to copy. A ``None`` plan revisits the whole stream.

    ``matched`` readings already equal the source. ``pending`` readings
    must be written, and under ``overwrite`` they include the
    ``conflicts``. Under ``keep``, conflicts are neither matched nor
    pending, because the destination value stays.
    """

    total: int
    matched: int
    windows: list[_Window] | None
    conflicts: int = 0
    pending: int = 0


@dataclass
class _Registration:
    """One physical stream and the metadata attached to each linked point.

    A ``None`` point stands for the generated property that registration
    creates for a stream without a plant property.
    """

    source_id: str
    stream_name: str
    value_kind: str | None
    points: dict[str | None, dict[str, str]] = field(default_factory=dict)


def _catalog(
    client: AcquiriumClient, *, only: Collection[str] | None = None,
) -> dict[str, _Registration]:
    """Read each canonical stream once, with all of its property links."""
    result = client.sparql_query(_STREAMS, include_dependencies=False, wait_for_fresh=True)
    streams: dict[str, _Registration] = {}
    for row in result["rows"]:
        registration = {key: value for key, value in zip(result["columns"], row) if value is not None}
        uri = registration.pop("uri")
        if only is not None and uri not in only:
            continue
        source, name = registration["source_id"], registration["stream_name"]
        if source.startswith((DERIVED_SOURCE_PREFIX, EXPERIMENT_SOURCE_PREFIX)):
            continue
        if uri != str(compute_stream_uri(source, name)):
            raise ValueError(f"Stream {source}/{name} has a noncanonical URI: {uri}")
        point = registration.get("property_uri")
        if point == f"{uri}__point":
            # Stream registration recreates this default point on the destination.
            point = None
        kind = registration.get("value_kind")
        stream = streams.get(uri)
        if stream is None:
            stream = streams[uri] = _Registration(source, name, kind)
        elif (stream.source_id, stream.stream_name, stream.value_kind) != (source, name, kind):
            raise ValueError(f"Stream {source}/{name} has conflicting registration metadata")
        metadata = {key: registration[key] for key in ("unit", "quantity_kind") if key in registration}
        if stream.points.setdefault(point, metadata) != metadata:
            raise ValueError(f"Stream {source}/{name} has conflicting metadata for property {point}")
    return streams


def _registration_updates(uri: str, stream: _Registration, prior: _Registration | None) -> list[dict[str, str]]:
    """Check existing links and return registrations for missing fields and links."""
    previous_points = prior.points if prior is not None else {}
    prior_kind = prior.value_kind if prior is not None else None
    if prior_kind is not None and prior_kind != stream.value_kind:
        raise ValueError(f"Destination value_kind differs for stream {uri}")
    for point, metadata in previous_points.items():
        if point in stream.points:
            matching = (stream.points[point],)
        elif point is None:
            # A registration can attach a previously generated point to the
            # plant. Validate carried metadata against the new links first.
            matching = stream.points.values()
        else:
            raise ValueError(f"Destination property_uri differs for stream {uri}")
        for key, value in metadata.items():
            if any(fields.get(key) != value for fields in matching):
                raise ValueError(f"Destination {key} differs for stream {uri}")

    identity = {"source_id": stream.source_id, "stream_name": stream.stream_name}
    if stream.value_kind is not None:
        identity["value_kind"] = stream.value_kind
    updates = []
    for point, metadata in stream.points.items():
        previous = previous_points.get(point)
        if previous != metadata:
            request = {**identity, **{key: value for key, value in metadata.items() if key not in (previous or {})}}
            if point is not None:
                request["property_uri"] = point
            updates.append(request)
    if not updates and prior_kind != stream.value_kind:
        point = next(iter(stream.points))
        if point is not None:
            identity["property_uri"] = point
        updates.append(identity)
    return updates


def _typed_batches(
    client: AcquiriumClient, uri: str, window: _Window | None = None,
) -> Iterator[pl.DataFrame]:
    """Read physical values in timestamp order with exact nanosecond keys."""
    bounds = window.bounds() if window is not None else {}
    with closing(client.timeseries_batches(
        uri, value_mode="typed", view="stored", timeout=_READ_TIMEOUT_S, **bounds,
    )) as batches:
        for batch in batches:
            if batch.is_empty():
                continue
            if (batch["number"].is_not_null() & batch["text"].is_not_null()).any():
                raise ValueError(f"Typed export for {uri} has both number and text at one timestamp")
            if (batch["number"].is_null() & batch["text"].fill_null("").str.strip_chars().eq("")).any():
                raise ValueError(f"Typed export for {uri} has no value at a timestamp")
            yield batch.select(pl.col("ts").dt.epoch("ns"), "number", "text")


def _compare(
    source: AcquiriumClient | None, target: AcquiriumClient | None, uri: str, window: _Window | None = None,
    *, on_conflict: str, retained: pl.DataFrame | None = None,
) -> Iterator[_Slice]:
    """Yield the source readings and the writes they need in timestamp-aligned slices.

    A left join gives each source reading either a matching timestamp to
    compare or a gap to fill. Readings found only on the destination stay
    outside the result. Keeping separate numeric and text columns preserves
    the distinction between values such as ``1.0`` and ``"1.0"``.
    Under ``fail`` the first differing reading raises ``ValueError``.
    Omit the target on an empty destination and substitute retained rows
    for the source on readback. Both paths share the same timestamp merge.
    """
    with ExitStack() as stack:
        readings = (iter([retained]) if retained is not None else
                    stack.enter_context(closing(_typed_batches(source, uri, window))))
        existing = (iter(()) if target is None else
                    stack.enter_context(closing(_typed_batches(target, uri, window))))
        current = next(existing, None)
        for batch in readings:
            while not batch.is_empty():
                # Consume only the range covered by both cursors. A page
                # on either server can span several pages on the other.
                while current is not None and current["ts"][-1] < batch["ts"][0]:
                    current = next(existing, None)
                if current is None or current["ts"][0] > batch["ts"][-1]:
                    yield _Slice(batch, batch, 0)
                    break
                through = min(batch["ts"][-1], current["ts"][-1])
                count = batch["ts"].search_sorted(through, side="right")
                expected, batch = batch.head(count), batch.slice(count)
                end = current["ts"].search_sorted(through, side="right")
                compared = expected.join(current.head(end), on="ts", how="left", suffix="_target")
                current = current.slice(end) if end < len(current) else next(existing, None)
                present = pl.col("number_target").is_not_null() | pl.col("text_target").is_not_null()
                differs = present & (
                    pl.col("number").ne_missing(pl.col("number_target"))
                    | pl.col("text").ne_missing(pl.col("text_target"))
                )
                if on_conflict == "fail":
                    conflict = compared.filter(differs)["ts"].min()
                    if conflict is not None:
                        raise ValueError(f"Destination readings differ for {uri} at {conflict} UTC nanoseconds")
                conflicts = compared.select(differs.sum()).item()
                # A write replaces the whole reading at its key, so overwriting a
                # conflict is the same request as filling a gap.
                needed = ~present | differs if on_conflict == "overwrite" else ~present
                writes = compared.filter(needed).select("ts", "number", "text")
                if conflicts and on_conflict == "keep":
                    # Only pre-existing conflicts are exempt. A wrong value at
                    # a newly written key must fail even under keep.
                    expected = compared.select("ts", *[
                        pl.when(differs).then(pl.col(c + "_target")).otherwise(pl.col(c)).alias(c)
                        for c in ("number", "text")
                    ])
                yield _Slice(expected, writes, conflicts)


def _inspect(
    source: AcquiriumClient, target: AcquiriumClient, uri: str, update: Callable[[int], None],
    *, on_conflict: str,
) -> _Inspection:
    """Preflight one populated stream and plan the ranges to revisit."""
    total = matched = conflicts = pending = 0
    windows: list[_Window] | None = []
    with closing(_compare(source, target, uri, on_conflict=on_conflict)) as slices:
        for part in slices:
            timestamps, writes = part.expected["ts"], part.writes
            total += len(timestamps)
            conflicts += part.conflicts
            pending += len(writes)
            # Under overwrite the conflicts are among the writes already.
            kept = part.conflicts if on_conflict == "keep" else 0
            matched += len(timestamps) - len(writes) - kept
            update(total)
            if windows is None or writes.is_empty():
                continue
            # Track one range per slice with writes. Count the other rows inside
            # it too, so copy and verification can check what the range returned.
            start, end = writes["ts"].min(), writes["ts"].max()
            rows = timestamps.is_between(start, end).sum()
            if windows and start == windows[-1].end + 1:
                previous = windows.pop()
                windows.append(_Window(previous.start, end, previous.rows + rows))
            elif len(windows) < _MAX_WINDOWS:
                windows.append(_Window(start, end, rows))
            else:
                windows = None
    # Widely scattered gaps can make bounded reads cover most of the stream.
    # In that case a single range avoids repeated HTTP setup on each pass.
    if windows is not None and sum(window.rows for window in windows) * 2 > total:
        windows = None
    return _Inspection(total, matched, windows, conflicts, pending)


def _write_batch(target: AcquiriumClient, registration: _Registration, batch: pl.DataFrame) -> None:
    """Write ``ts``/``number``/``text`` rows through live ingest and wait for them.

    An Arrow ``value`` column has one type, so numbers and text go in separate
    requests. A Float64 value is stored bit for bit; text keeps its spelling.
    """
    for column in ("number", "text"):
        rows = batch.filter(pl.col(column).is_not_null())
        if rows.is_empty():
            continue
        table = rows.select(
            pl.col("ts").cast(pl.Datetime("ns", "UTC")),
            pl.lit(registration.stream_name).alias("stream_name"),
            pl.col(column).alias("value"),
        ).to_arrow()
        result = target.insert_timeseries_arrow(registration.source_id, table)
        last = result["receipts"][-1]
        if not last["published"]:
            # A positive write wait can expire after durable admission.
            # Observe publication only. Live evaluation is the final barrier
            # for the whole import and can lag behind many verified chunks.
            deadline = monotonic() + _READ_TIMEOUT_S
            while (status := target.engine_status())["applied"] < last["sequence"]:
                if status["fault"]:
                    raise RuntimeError(f"Destination publication failed: {status['fault']}")
                if monotonic() >= deadline:
                    raise TimeoutError(f"Destination receipt {last['sequence']} is still pending")
                sleep(0.1)


def _verify_chunk(target, uri, rows, *, allow_gaps=False):
    """Check retained values. Only an interrupted write may still have gaps."""
    bounds = _Window(rows["ts"][0], rows["ts"][-1], len(rows))
    # Fail on any differing value during recovery. A missing key will be
    # picked up by the next inspection. Normal readback requires every key.
    policy = "fail" if allow_gaps else "overwrite"
    with closing(_compare(None, target, uri, bounds, retained=rows, on_conflict=policy)) as checks:
        unresolved = sum(len(check.writes) for check in checks)
    if unresolved and not allow_gaps:
        raise RuntimeError(
            f"Verification failed for {uri}: {unresolved} of {len(rows)} readings "
            "are still missing or different"
        )


def _copy_range(source, target, uri, registration, window, update, *, empty, on_conflict, expected):
    """Copy one planned range and verify at most ten request batches at a time.

    The source stays stationary. The initial destination read remains pinned
    while separate reads verify each published chunk. Destination-only rows
    never enter the buffer, even across a large gap between source readings.
    """
    writes = []
    total = buffered = 0

    def flush():
        """Verify the entire buffered range before releasing its source rows."""
        rows = pl.concat(expected)
        if writes:
            # insert_timeseries_arrow splits each value column at the
            # request limit. Waiting on its final receipt covers every
            # earlier request without serializing admission on publication.
            _write_batch(target, registration, pl.concat(writes))
        _verify_chunk(target, uri, rows)
        expected.clear()
        writes.clear()

    with closing(_compare(source, None if empty else target, uri, window,
                          on_conflict=on_conflict)) as slices:
        for part in slices:
            offset = 0
            while offset < len(part.expected):
                chunk = part.expected.slice(offset, 10 * MAX_REQUEST_ROWS - buffered)
                expected.append(chunk)
                if len(part.writes) == len(part.expected):
                    writes.append(chunk)
                elif not part.writes.is_empty():
                    subset = part.writes.filter(pl.col("ts").is_between(chunk["ts"][0], chunk["ts"][-1]))
                    if not subset.is_empty():
                        writes.append(subset)
                buffered += len(chunk)
                offset += len(chunk)
                total += len(chunk)
                if buffered == 10 * MAX_REQUEST_ROWS:
                    flush()
                    buffered = 0
                update(total)
    if buffered:
        flush()
    if window is not None and total != window.rows:
        raise RuntimeError(f"Source reading count changed during migration for {uri}")
    return total


def _copy_stream(
    source: AcquiriumClient, target: AcquiriumClient, uri: str, registration: _Registration,
    checked: _Inspection | None, source_count: int, label: str, progress: Callable[[str], None],
    *, on_conflict: str, expected: list[pl.DataFrame],
) -> int:
    """Copy and verify one physical stream once it has been inspected.

    ``checked`` is ``None`` only when the destination holds no readings
    for the stream. Return the number of equal readings. Under ``keep``, conflicting readings are
    left on the destination and are not counted as equal.
    """
    if checked is not None:
        if checked.total != source_count:
            raise RuntimeError(f"Source reading count changed during migration for {uri}")
        if checked.pending == 0:
            return checked.matched

    windows = None if checked is None else checked.windows
    scope = "empty destination" if checked is None else "whole-stream scan"
    total = 0
    if windows is not None:
        scope = f"{len(windows)} gap window(s)"
        total = source_count - sum(window.rows for window in windows)
    with _progress(progress, f"Copying and verifying {label} ({scope})") as update:
        for window in (None,) if windows is None else windows:
            total += _copy_range(
                source, target, uri, registration, window, lambda n: update(total + n),
                empty=checked is None, on_conflict=on_conflict, expected=expected,
            )
    if total != source_count:
        raise RuntimeError(f"Source reading count changed during migration for {uri}")
    kept = checked.conflicts if checked is not None and on_conflict == "keep" else 0
    return total - kept


def migrate_readings(
    source: AcquiriumClient,
    target: AcquiriumClient,
    *,
    dry_run: bool,
    report: Callable[[str], None],
    progress: Callable[[str], None] = _quiet,
    workers: int = 1,
    retries: int = 0,
    on_conflict: str = "fail",
) -> None:
    """Plan or copy missing raw readings using the server APIs.

    Dry runs stop after preflight. A copy preserves destination-only
    readings and verifies imported readings against the source.
    ``on_conflict`` decides what happens when both servers hold different
    readings at one timestamp: ``fail`` stops before any write, ``keep``
    leaves the destination reading, and ``overwrite`` replaces it with the
    source reading. It does not cover registration metadata, whose
    differences always fail. Fence external writes to raw streams on both
    servers so their readings stay stable across
    passes, and run one migration per destination. ``workers`` limits the
    number of streams processed at once.
    ``retries`` is how many times to repeat the server checks or one
    stream's step after a transient error; other streams continue while
    one waits. The callbacks receive summary lines and optional live progress.
    """
    if workers < 1:
        raise ValueError("Migration workers must be at least 1")
    if retries < 0:
        raise ValueError("Migration retries must be at least 0")
    if on_conflict not in CONFLICT_POLICIES:
        raise ValueError(f"Conflict policy must be one of {', '.join(CONFLICT_POLICIES)}")
    if source.address == target.address:
        raise ValueError("Source and destination must be different servers")

    started = monotonic()

    def survey():
        """Check both servers, then read registrations and counts. Nothing here writes."""
        progress("Checking source and destination servers...")
        source.health()
        for name, client in (("source", source), ("destination", target)):
            status = client.engine_status()
            if status.get("layout") != 11:
                raise ValueError(
                    f"The {name} server uses an incompatible storage format. "
                    "Both servers must use the Escapement 0.5 storage format."
                )
            if status["accepted"] != status["applied"] or status["fault"]:
                raise ValueError(f"The {name} has pending or failed writes. Wait for it to drain before migrating")
        # A resumed destination may already have canonical replacements.
        # Keep preflight, copying and verification on the same physical
        # streams even while their derived outputs are catching up.

        progress("Reading stream registrations and row counts...")
        source_streams = _catalog(source)
        target_streams = _catalog(target, only=source_streams.keys())
        # Counts must describe the same physical streams as the typed export.
        source_info = source.timeseries_info_batch(list(source_streams), view="stored") if source_streams else {}
        if source_streams.keys() - source_info.keys():
            raise ValueError("The source server did not report counts for all registered streams")
        populated = target.timeseries_exists_batch(list(target_streams), view="stored") if target_streams else set()
        return source_streams, target_streams, source_info, populated

    source_streams, target_streams, source_info, populated = _retrying(
        survey, retries=retries, label="Checking servers", log=progress,
    )

    output_lock = Lock()

    def notify(message: str) -> None:
        with output_lock:
            progress(message)

    def retry(label: str, call: Callable[[], object]):
        return _retrying(call, retries=retries, label=label, log=notify)

    def inspect_stream(source_client, target_client, item):
        index, uri = item
        registration = source_streams[uri]
        stream = f"{registration.source_id}/{registration.stream_name}"
        label = f"Preflight ({index}/{len(populated)}) {stream}"

        def inspect():
            with _progress(notify, label) as update:
                return _inspect(source_client, target_client, uri, update, on_conflict=on_conflict)
        return uri, retry(label, inspect)

    def copy_stream(source_client, target_client, item):
        index, (uri, registration) = item
        stream = f"{registration.source_id}/{registration.stream_name}"
        label = f"({index}/{len(source_streams)}) {stream}"
        checked = inspected.get(uri)
        conflicts = None
        attempts = 0
        # One bounded chunk survives a lost admission or verification reply.
        # Its expected values already include any pre-existing kept conflicts.
        expected: list[pl.DataFrame] = []

        def copy():
            nonlocal attempts, checked, conflicts
            attempts += 1
            if expected:
                if on_conflict == "keep":
                    # Replanning would silently keep a corrupt new value. Check
                    # every present key first. Missing keys remain gaps to fill.
                    _verify_chunk(target_client, uri, pl.concat(expected), allow_gaps=True)
                expected.clear()
            if attempts > 1 or not preflight:
                # Without a global preflight the stream plans its own copy.
                # After a failure the attempt may have published some
                # readings, so plan from the destination as it is now.
                checked = None
                exists = (
                    uri in populated if attempts == 1
                    else uri in target_client.timeseries_exists_batch([uri], view="stored")
                )
                if exists:
                    verb = "Checking" if attempts == 1 else "Rechecking"
                    with _progress(notify, f"{verb} {label}") as update:
                        checked = _inspect(source_client, target_client, uri, update, on_conflict=on_conflict)
            # Count the first completed inspection, even if the initial read
            # failed. Partial overwrites can reduce the count on later retries.
            if conflicts is None:
                conflicts = checked.conflicts if checked is not None else 0
            return _copy_stream(
                source_client, target_client, uri, registration,
                checked, source_info[uri].row_count, label, notify, on_conflict=on_conflict, expected=expected,
            )
        actual = retry(f"Copying {label}", copy)
        return stream, actual, conflicts

    with _stream_pool(source, target, min(workers, len(source_streams) or 1)) as run:
        registrations = []
        changed_streams = 0
        for uri, registration in source_streams.items():
            updates = _registration_updates(uri, registration, target_streams.get(uri))
            if updates:
                registrations.extend(updates)
                changed_streams += 1

        # Under ``fail``, finish every inspection before mutating destination
        # registrations or data, so one conflict stops the run before any write.
        # A policy that resolves conflicts gains nothing from that gate, so
        # each stream compares itself when its copy starts. Dry runs still
        # inspect everything because counting is all they do.
        preflight = dry_run or on_conflict == "fail"
        inspected: dict[str, _Inspection] = {}
        if preflight:
            candidates = (uri for uri in source_streams if uri in populated)
            inspected = dict(run(enumerate(candidates, start=1), inspect_stream))

        source_rows = sum(source_info[uri].row_count for uri in source_streams)
        report(f"Found {len(source_streams)} raw streams and {source_rows} source rows.")
        if inspected:
            report(f"Verified {sum(check.matched for check in inspected.values())} already copied readings.")
            found = sum(check.conflicts for check in inspected.values())
            if found:
                action = "keep" if on_conflict == "keep" else "overwrite"
                report(f"Found {found} conflicting destination readings to {action}.")
        if dry_run:
            progress(f"Dry run finished ({monotonic() - started:.1f}s).")
            return

        # Register before admitting any readings. Even a retry with no
        # remaining gaps must release the deferral left by an interrupted run.
        deferred = bool(source_rows)
        if deferred:
            retry("Deferring first seals on destination", target.begin_migration_import)

        # Register even empty streams before workers start writing readings.
        if registrations:
            progress(f"Registering destination streams ({changed_streams:,})...")
            # Registration checks the metadata already present, so resending it is safe.
            retry("Registering destination streams", lambda: target.register_streams(registrations))
        verified = resolved = 0
        resolution = "Kept" if on_conflict == "keep" else "Overwrote"
        for stream, actual, conflicts in run(enumerate(source_streams.items(), start=1), copy_stream):
            verified += actual
            resolved += conflicts
            if conflicts:
                with output_lock:
                    report(f"{resolution} {conflicts} conflicting destination readings for {stream}.")

    if deferred:
        retry("Releasing destination import after verification", target.finish_migration_import)

    report(f"Verified {verified} readings in {len(source_streams)} destination streams.")
    if resolved:
        report(f"{resolution} {resolved} conflicting destination readings in total.")
    progress(f"Migration finished ({monotonic() - started:.1f}s).")

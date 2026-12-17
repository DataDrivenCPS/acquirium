"""Copy registered raw readings from an older Acquirium server into Escapement.

Migration checks all registrations and populated streams before submitting
writes. The later copy and verification passes can use the preflight's gap
ranges to avoid rereading history that already matches.

A conflict is a timestamp where the destination already holds a different
reading than the legacy server. The ``on_conflict`` policy decides what
happens to it. ``fail``, the default, stops the run in the global preflight
before anything is written. ``keep`` leaves the destination reading and
``overwrite`` replaces it with the legacy one. Under either of those a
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
from acquirium.internals.timestamps import datetime_from_ns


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
_VALUE_MODES = ("numeric", "text")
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

    def bounds(self) -> dict[str, str | None]:
        # Older servers parse microseconds and include the end. Escapement
        # excludes it. Request a superset and filter to the closed window.
        start = self.start // 1_000
        end = self.end // 1_000 + 1
        return {
            "start": datetime_from_ns(self.start).isoformat() if start * 1_000 >= -(2**63) else None,
            "end": datetime_from_ns(self.end + 1_000).isoformat() if end * 1_000 < 2**63 else None,
        }


@dataclass(frozen=True)
class _Slice:
    """One timestamp-aligned stretch of a stream comparison.

    ``timestamps`` holds every source reading in the stretch. ``writes``
    holds the source readings the destination still needs: the missing
    ones, plus the conflicting ones under ``overwrite``. ``conflicts``
    counts readings whose destination value differs, whether or not
    ``writes`` includes them.
    """

    timestamps: pl.Series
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
    client: AcquiriumClient, *, legacy: bool = False, only: Collection[str] | None = None,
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
        if legacy and source.startswith((DERIVED_SOURCE_PREFIX, EXPERIMENT_SOURCE_PREFIX)):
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


def _infer_numeric_kind(client: AcquiriumClient, uri: str) -> bool:
    """Recover the effective numeric kind from a legacy default read.

    SQL-backed servers keep their inferred kind outside RDF. The default
    Arrow value column exposes the effective kind even when the first row
    is a text fault whose numeric value is null. Empty responses from older
    servers use a generic schema, so they cannot establish a kind.
    """
    first = client.timeseries_df(uri, limit=1, view="stored")
    return not first.is_empty() and first.schema["value"].is_numeric()


def _batches(
    client: AcquiriumClient, uri: str, mode: str, window: _Window | None = None,
) -> Iterator[pl.DataFrame]:
    bounds = window.bounds() if window is not None else {}
    with closing(
        client.timeseries_batches(
            uri, value_mode=mode, view="stored", timeout=_READ_TIMEOUT_S, **bounds,
        )
    ) as batches:
        for batch in batches:
            if batch.is_empty():
                continue
            # Legacy microseconds and Escapement nanoseconds share this UTC key.
            batch = batch.select(pl.col("ts").dt.epoch("ns"), "value")
            if window is not None:
                batch = batch.filter(pl.col("ts").is_between(window.start, window.end))
            if not batch.is_empty():
                yield batch


def _blank(value: pl.Expr) -> pl.Expr:
    """Text that live ingest treats as no reading: empty or only whitespace."""
    return value.str.strip_chars().str.len_chars() == 0


def _typed_batches(
    client: AcquiriumClient, uri: str, mode: str, window: _Window | None = None,
) -> Iterator[pl.DataFrame]:
    """The ``mode`` readings as ``ts``, ``number`` and ``text`` columns.

    Blank legacy text is left out: live ingest stores no reading for it, so
    it is counted with the rows that have no value instead of being copied.
    """
    with closing(_batches(client, uri, mode, window)) as batches:
        for batch in batches:
            if mode == "text":
                batch = batch.filter(~_blank(pl.col("value").cast(pl.String)))
                if batch.is_empty():
                    continue
            yield batch.select(
                "ts",
                (pl.col("value") if mode == "numeric" else pl.lit(None)).cast(pl.Float64).alias("number"),
                (pl.col("value") if mode == "text" else pl.lit(None)).cast(pl.String).alias("text"),
            )


def _compare(
    source: AcquiriumClient, target: AcquiriumClient, uri: str, window: _Window | None = None,
    *, on_conflict: str = "fail",
) -> Iterator[_Slice]:
    """Yield the source readings and the writes they need in timestamp-aligned slices.

    A left join gives each source reading either a matching timestamp to
    compare or a gap to fill. Readings found only on the destination stay
    outside the result. Keeping separate numeric and text columns preserves
    the distinction between values such as ``1.0`` and ``"1.0"``.
    Under ``fail`` the first differing reading raises ``ValueError``.
    """
    with ExitStack() as stack:
        readers = [
            stack.enter_context(closing(_typed_batches(client, uri, mode, window)))
            for client in (source, target) for mode in _VALUE_MODES
        ]
        heads = [next(reader, None) for reader in readers]
        while heads[0] is not None or heads[1] is not None:
            # The earliest batch end is the last timestamp all readers can
            # compare now. Keep any later rows for the next iteration.
            through = min(batch["ts"][-1] for batch in heads if batch is not None)
            source_parts, target_parts = [], []
            for index, batch in enumerate(heads):
                if batch is None or batch["ts"][0] > through:
                    continue
                count = batch["ts"].search_sorted(through, side="right")
                (source_parts if index < 2 else target_parts).append(batch.slice(0, count))
                heads[index] = batch.slice(count) if count < len(batch) else next(readers[index], None)

            if not source_parts:
                continue
            expected = pl.concat(source_parts)
            if not target_parts:
                yield _Slice(expected["ts"], expected, 0)
                continue
            compared = expected.join(pl.concat(target_parts), on="ts", how="left", suffix="_target")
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
            yield _Slice(expected["ts"], compared.filter(needed).select("ts", "number", "text"), conflicts)


def _inspect(
    source: AcquiriumClient, target: AcquiriumClient, uri: str, update: Callable[[int], None],
    *, on_conflict: str = "fail",
) -> _Inspection:
    """Preflight one populated stream and plan the ranges to revisit."""
    total = matched = conflicts = pending = 0
    windows: list[_Window] | None = []
    with closing(_compare(source, target, uri, on_conflict=on_conflict)) as slices:
        for part in slices:
            timestamps, writes = part.timestamps, part.writes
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


def _compare_ranges(
    source: AcquiriumClient, target: AcquiriumClient, uri: str, windows: list[_Window] | None,
    *, on_conflict: str = "fail",
) -> Iterator[_Slice]:
    """Compare the planned ranges and check their preflight row counts."""
    for window in (None,) if windows is None else windows:
        total = 0
        with closing(_compare(source, target, uri, window, on_conflict=on_conflict)) as slices:
            for part in slices:
                total += len(part.timestamps)
                yield part
        if window is not None and total != window.rows:
            raise RuntimeError(f"Legacy reading count changed during migration for {uri}")


def _count_unresolved(
    source: AcquiriumClient, target: AcquiriumClient, uri: str, windows: list[_Window] | None,
    update: Callable[[int], None], *, on_conflict: str = "fail",
) -> tuple[int, int]:
    """Return the source readings compared and how many still need a write.

    After a successful copy nothing is unresolved. Under ``keep``,
    conflicts are left in place on purpose and do not count.
    """
    total = unresolved = 0
    with closing(_compare_ranges(source, target, uri, windows, on_conflict=on_conflict)) as slices:
        for part in slices:
            total += len(part.timestamps)
            unresolved += len(part.writes)
            update(total)
    return total, unresolved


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
            target.wait(last)


def _copy_missing(
    source: AcquiriumClient, target: AcquiriumClient, uri: str, registration: _Registration,
    windows: list[_Window] | None, update: Callable[[int], None], *, on_conflict: str = "fail",
) -> int:
    """Submit only the rows the destination needs and return the total source readings examined.

    Those rows are the missing readings, plus the conflicting ones under ``overwrite``.
    """
    pending: list[pl.DataFrame] = []
    total = buffered = 0
    with closing(_compare_ranges(source, target, uri, windows, on_conflict=on_conflict)) as slices:
        for part in slices:
            total += len(part.timestamps)
            missing = part.writes
            update(total)
            while not missing.is_empty():
                count = min(MAX_REQUEST_ROWS - buffered, len(missing))
                pending.append(missing.slice(0, count))
                buffered += count
                missing = missing.slice(count)
                if buffered == MAX_REQUEST_ROWS:
                    _write_batch(target, registration, pl.concat(pending))
                    pending.clear()
                    buffered = 0
    if pending:
        _write_batch(target, registration, pl.concat(pending))
    return total


def _check_valueless_rows(
    source: AcquiriumClient, uri: str, legacy_count: int, copyable: int,
    update: Callable[[int], None],
) -> int:
    """Confirm that any rows missing from the typed reads really have no value.

    A row has no value when it is null or holds blank text.
    """
    rows = valueless = 0
    # Unlike numeric and text reads, the legacy coalesced read returns null
    # rows. Only scan it when the typed reads do not explain the legacy count.
    with closing(
        source.timeseries_batches(uri, value_mode="coalesce", view="stored", timeout=_READ_TIMEOUT_S)
    ) as batches:
        for batch in batches:
            rows += len(batch)
            valueless += batch.select(
                (pl.col("value").is_null() | _blank(pl.col("value").cast(pl.String))).sum()
            ).item()
            update(rows)

    if rows != legacy_count or copyable + valueless != legacy_count:
        raise RuntimeError(
            f"Legacy counts disagree for {uri}: reported {legacy_count} rows, "
            f"found {copyable} readings and {valueless} rows with no value"
        )
    return valueless


def _copy_stream(
    source: AcquiriumClient, target: AcquiriumClient, uri: str, registration: _Registration,
    checked: _Inspection | None, legacy_count: int, label: str, progress: Callable[[str], None],
    *, on_conflict: str = "fail",
) -> tuple[int, int]:
    """Copy and verify one physical stream once it has been inspected.

    ``checked`` is ``None`` only when the destination holds no readings
    for the stream. Return the readings now equal on both servers and the
    legacy rows with no value. Under ``keep``, conflicting readings are
    left on the destination and are not counted as equal.
    """
    kept = checked.conflicts if checked is not None and on_conflict == "keep" else 0
    if checked is not None and checked.pending == 0:
        # The preflight already compared this entire stream and found nothing to write.
        copyable, actual = checked.total, checked.matched
    else:
        windows = None if checked is None else checked.windows
        verified_in_preflight = 0
        if checked is not None:
            if windows is not None:
                verified_in_preflight = checked.total - sum(window.rows for window in windows)
            scope = "whole-stream scan"
            if windows is not None:
                unit = "window" if len(windows) == 1 else "windows"
                scope = f"{len(windows)} gap {unit}"
            with _progress(progress, f"Copying {label} ({scope})") as update:
                copyable = _copy_missing(
                    source, target, uri, registration, windows, update, on_conflict=on_conflict,
                )
                if checked.total != copyable + verified_in_preflight:
                    raise RuntimeError(f"Legacy reading count changed during migration for {uri}")
        else:
            # An empty destination can take the original Arrow batches.
            copyable = 0
            with _progress(progress, f"Copying {label} (empty destination)") as update:
                for mode in _VALUE_MODES:
                    with closing(_typed_batches(source, uri, mode)) as batches:
                        for batch in batches:
                            _write_batch(target, registration, batch)
                            copyable += len(batch)
                            update(copyable)
        with _progress(progress, f"Verifying {label}") as update:
            total, unresolved = _count_unresolved(
                source, target, uri, windows, update, on_conflict=on_conflict,
            )
            if total != copyable:
                raise RuntimeError(f"Legacy reading count changed during migration for {uri}")
            if unresolved:
                # Overwrites can land here when ingest stores a value differently
                # than the source holds it, as with legacy text on a numeric stream.
                raise RuntimeError(
                    f"Verification failed for {uri}: {unresolved} of {copyable} readings "
                    "are still missing or different"
                )
        copyable += verified_in_preflight
        # Kept conflicts are the only source readings the destination does not match.
        actual = copyable - kept
    valueless = 0
    if legacy_count != copyable:
        with _progress(progress, f"Checking legacy rows with no value for {label}") as update:
            valueless = _check_valueless_rows(source, uri, legacy_count, copyable, update)
    return actual, valueless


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
    legacy reading. It does not cover registration metadata, whose
    differences always fail. Keep
    ingestion paused on both servers so their readings stay stable across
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
        try:
            source_status = source.engine_status()
        except HTTPError as error:
            if error.response is None or error.response.status_code != 404:
                raise
        else:
            # An older Escapement server can export its published readings over HTTP.
            if source_status["accepted"] != source_status["applied"] or source_status["fault"]:
                raise ValueError("The source has pending or failed writes. Wait for it to drain before migrating")

        try:
            status = target.engine_status()
        except HTTPError as error:
            if error.response is None or error.response.status_code != 404:
                raise
            raise ValueError("The destination must be a running Escapement server") from error
        if status["accepted"] != status["applied"] or status["fault"]:
            raise ValueError("The destination has pending or failed writes. Wait for it to drain before migrating")
        if target.list_transforms()["transforms"]:
            raise ValueError("Start with a destination that has no installed apps")

        progress("Reading stream registrations and row counts...")
        legacy_streams = _catalog(source, legacy=True)
        target_streams = _catalog(target, only=legacy_streams.keys())
        # Counts must describe the same physical streams as the typed export.
        source_info = source.timeseries_info_batch(list(legacy_streams), view="stored") if legacy_streams else {}
        if legacy_streams.keys() - source_info.keys():
            raise ValueError("The legacy server did not report counts for all registered streams")
        populated = target.timeseries_exists_batch(list(target_streams), view="stored") if target_streams else set()
        return legacy_streams, target_streams, source_info, populated

    legacy_streams, target_streams, source_info, populated = _retrying(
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
        registration = legacy_streams[uri]
        stream = f"{registration.source_id}/{registration.stream_name}"
        label = f"Preflight ({index}/{len(populated)}) {stream}"

        def inspect():
            with _progress(notify, label) as update:
                return _inspect(source_client, target_client, uri, update, on_conflict=on_conflict)
        return uri, retry(label, inspect)

    def copy_stream(source_client, target_client, item):
        index, (uri, registration) = item
        stream = f"{registration.source_id}/{registration.stream_name}"
        label = f"({index}/{len(legacy_streams)}) {stream}"
        checked = inspected.get(uri)
        conflicts = checked.conflicts if checked is not None else 0
        attempts = 0

        def copy():
            nonlocal attempts, checked, conflicts
            attempts += 1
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
                    if attempts == 1:
                        # A retry after partial overwrites finds fewer; report what the run found.
                        conflicts = checked.conflicts
            return _copy_stream(
                source_client, target_client, uri, registration,
                checked, source_info[uri].row_count, label, notify, on_conflict=on_conflict,
            )
        actual, valueless = retry(f"Copying {label}", copy)
        return stream, actual, valueless, conflicts

    with _stream_pool(source, target, min(workers, len(legacy_streams) or 1)) as run:
        # Read only missing kinds. Ingest stores each value by its stream's
        # registered kind, so registration must publish it before copying.
        untyped = (uri for uri, registration in legacy_streams.items()
                   if registration.value_kind is None and source_info[uri].row_count)

        def probe_kind(source_client, _target_client, uri):
            return uri, retry(f"Reading the value kind of {uri}", lambda: _infer_numeric_kind(source_client, uri))

        for uri, numeric in run(untyped, probe_kind):
            # An unstated kind means numeric here, so a legacy text stream
            # must say so.
            legacy_streams[uri].value_kind = "numeric" if numeric else "text"

        registrations = []
        changed_streams = 0
        for uri, registration in legacy_streams.items():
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
            candidates = (uri for uri in legacy_streams if uri in populated)
            inspected = dict(run(enumerate(candidates, start=1), inspect_stream))

        legacy_rows = sum(source_info[uri].row_count for uri in legacy_streams)
        report(f"Found {len(legacy_streams)} raw streams and {legacy_rows} legacy rows.")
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
        deferred = bool(legacy_rows)
        if deferred:
            try:
                retry("Deferring first seals on destination", target.begin_migration_import)
            except HTTPError as error:
                if error.response is None or error.response.status_code != 404:
                    raise
                deferred = False
                progress("Destination lacks import deferral. Upgrade the destination server to defer sealing.")

        # Register even empty streams before workers start writing readings.
        if registrations:
            progress(f"Registering destination streams ({changed_streams:,})...")
            # Registration checks the metadata already present, so resending it is safe.
            retry("Registering destination streams", lambda: target.register_streams(registrations))
        verified = skipped = resolved = 0
        resolution = "Kept" if on_conflict == "keep" else "Overwrote"
        for stream, actual, valueless, conflicts in run(enumerate(legacy_streams.items(), start=1), copy_stream):
            verified += actual
            skipped += valueless
            resolved += conflicts
            if valueless:
                with output_lock:
                    report(f"Skipped {valueless} legacy rows with no value for {stream}.")
            if conflicts:
                with output_lock:
                    report(f"{resolution} {conflicts} conflicting destination readings for {stream}.")

    if deferred:
        retry("Releasing destination import after verification", target.finish_migration_import)

    report(f"Verified {verified} readings in {len(legacy_streams)} destination streams.")
    if skipped:
        report(f"Skipped {skipped} legacy rows with no value in total.")
    if resolved:
        report(f"{resolution} {resolved} conflicting destination readings in total.")
    progress(f"Migration finished ({monotonic() - started:.1f}s).")

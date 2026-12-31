from __future__ import annotations

import logging
import threading
from collections.abc import Callable

from acquirium.internals._log import insert_phases


log = logging.getLogger("acquirium.api")


class InsertStats:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._buckets: dict[str, dict[str, int | set[str]]] = {}

    def record(self, origin: str, rows: int, streams: list[str]) -> None:
        with self._lock:
            bucket = self._buckets.setdefault(origin, {"rows": 0, "streams": set()})
            bucket["rows"] += rows
            bucket["streams"].update(streams)

    def snapshot_and_reset(self) -> list[tuple[str, int, int]]:
        """Drain the interval's row and distinct-stream counts by ingest origin."""
        with self._lock:
            snapshot = [
                (origin, int(bucket["rows"]), len(bucket["streams"]))
                for origin, bucket in self._buckets.items()
            ]
            self._buckets = {}
        return snapshot


insert_stats = InsertStats()


def engine_progress(before: dict, after: dict) -> str | None:
    """What the engine did between two ``Engine.status()`` calls, or None if idle."""
    old, new = before.get("upkeep", {}), after.get("upkeep", {})

    def grew(key, a=old, b=new):
        return b.get(key, 0) - a.get(key, 0)

    accepted, applied = grew("accepted", before, after), grew("applied", before, after)
    if not (accepted or applied or after.get("pending") or grew("settled_rows") or grew("parquet_rows")):
        return None
    return (
        f"accepted {accepted} and published {applied} requests, {after.get('pending', 0)} pending; "
        f"settled {grew('settled_rows')} rows in {grew('settle_ns') / 1e6:.1f} ms, "
        f"cut {grew('cut_ns') / 1e6:.1f} ms, "
        f"swap wait {grew('swap_wait_ns') / 1e6:.1f} ms, swap hold {grew('swap_hold_ns') / 1e6:.1f} ms; "
        f"wrote {grew('parquet_rows')} Parquet rows, {grew('parquet_bytes') / 1e6:.1f} MB, "
        f"{after.get('sealed_files', 0)} files"
    )


def start_insert_summary_thread(
    stop_event: threading.Event,
    interval: float = 30.0,
    engine_status: Callable[[], dict] | None = None,
) -> threading.Thread:
    """Log insert counts every ``interval`` seconds. At DEBUG, also log the time
    spent in each insert phase and, with ``engine_status``, the engine's progress."""

    def _debug(previous: dict) -> dict:
        phases = insert_phases.summary()
        if phases:
            log.debug("insert phases in the last %.0fs: %s", interval, phases)
        if engine_status is None:
            return previous
        try:
            status = engine_status()
        except Exception:
            log.debug("engine status unavailable", exc_info=True)
            return previous
        progress = engine_progress(previous, status) if previous else None
        if progress:
            log.debug("engine in the last %.0fs: %s", interval, progress)
        return status

    def _run() -> None:
        # The first status is the baseline the first interval is measured from.
        status = _debug({}) if log.isEnabledFor(logging.DEBUG) else {}
        while not stop_event.wait(timeout=interval):
            if log.isEnabledFor(logging.DEBUG):
                status = _debug(status)
            for origin, rows, streams in insert_stats.snapshot_and_reset():
                if rows > 0:
                    log.info(
                        "insert_timeseries[%s]: %d rows across %d stream(s) in the last %.0fs",
                        origin,
                        rows,
                        streams,
                        interval,
                    )

    thread = threading.Thread(target=_run, daemon=True, name="acquirium-insert-summary")
    thread.start()
    return thread

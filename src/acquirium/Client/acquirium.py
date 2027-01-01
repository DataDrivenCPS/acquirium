from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from acquirium.internals.ranges import select_ranges
from .observations import RecomputePreview, TransformPreview
from typing import Any, Iterable, Mapping, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    import polars as pl
    import pyarrow as pa

from rdflib import URIRef

from acquirium.Client.explore.core import Query
from acquirium.Client.explore.expr import AttrProxy
from acquirium.declarations import CanonicalTransform, Transform, bind_queries
from acquirium.Client.writes import Receipt, Write, WriteResult, read_sequence
from acquirium.Client.client import Recomputation
from acquirium.Client.client import AcquiriumClient, CAPACITY_RETRY_S, DEFAULT_HEALTH_REQUEST_TIMEOUT
from acquirium.Client.streams import Stream
from acquirium.Experiments import Point, StudyService
from acquirium.internals.models import compute_stream_uri


class StreamDeletionFailed(RuntimeError):
    """A stream deletion stopped at a step it could not finish. ``record``
    holds the step and the ``error``; delete the stream again to resume."""

    def __init__(self, record: dict):
        super().__init__(f"deleting {record['source_id']}/{record['stream_name']} failed after "
                         f"step {record['step']!r}: {record['error']}")
        self.record = record


def _dt_to_iso(v: "str | datetime | None") -> "str | None":
    if v is None:
        return None
    return v.isoformat() if isinstance(v, datetime) else v


@dataclass
class Acquirium:
    """
    High level entry point for Acquirium.

    This class is intended to be the **user-facing client API**. It connects to the server and exposes
    a small set of convenience methods that should feel natural for end users.

    """


    # ---------- construction ----------
    def __init__(
            self,
            server_url: str = "127.0.0.1",
            server_port: int = 8000,
            use_ssl: bool = False,
            *,
            health_timeout: float | None = 60.0,
            token: str | None = None,
        ):
        """Connect to an Acquirium server.

        ``server_url`` is a host name, or a full address such as
        ``https://example.org/api`` for a server behind a reverse proxy. A full
        address carries its own scheme, port and path, so ``server_port`` and
        ``use_ssl`` are ignored. ``token`` is the access token of a server
        that requires one.

        The constructor waits up to ``health_timeout`` seconds (default 60)
        for the server's ``/health`` to answer, retrying while it boots, and
        raises ``ConnectionError`` if it never does. Pass
        ``health_timeout=None`` (or 0) to skip the check.

        Large inserts are split into requests automatically.
        """
        self.client = AcquiriumClient(
            server_url=server_url,
            server_port=server_port,
            use_ssl=use_ssl,
            token=token,
        )
        # Study owns user-facing declarations; the raw HTTP client remains
        # available below for ordinary Acquirium APIs.
        self.study = StudyService(self)
        if health_timeout:
            self._wait_for_server(health_timeout)

    @property
    def address(self) -> str:
        """The HTTP(S) address of the server this client is connected to."""
        return self.client.address

    def _wait_for_server(self, timeout: float) -> None:
        import time as _time
        deadline = _time.monotonic() + timeout
        last_err: Exception | None = None
        while True:
            remaining = deadline - _time.monotonic()
            if remaining <= 0:
                break
            try:
                self.client.health(timeout=min(DEFAULT_HEALTH_REQUEST_TIMEOUT, remaining))
                return
            except Exception as e:
                last_err = e
            remaining = deadline - _time.monotonic()
            if remaining > 0:
                _time.sleep(min(2.0, remaining))
        raise ConnectionError(
            f"Acquirium server at {self.client.base_url} did not answer /health "
            f"within {timeout:.0f}s (last error: {last_err}). Is the server "
            f"running? Start it with: acquirium server --config <config.toml>"
        )

    # ------------------------------------------------------------------
    # GRAPH API
    # ------------------------------------------------------------------

    def insert_graph(
        self,
        rdf_graph: str,
        format: str = "turtle",
        replace=True,
        *,
        source_id: str,
    ) -> dict[str, Any]:
        """
        Insert RDF graph into an explicitly owned deployment data graph.

        The text matcher searches the bundled ontologies only, so an insert
        does not change what text is matched to.

        Args:
            rdf_graph: RDF graph content as text.
            format: Format of the RDF data [turtle | n3 | xml | trix]
            replace: If True, replaces the selected graph. If False, appends to it.
            source_id: Data-graph owner. Use ``"plant"`` for the shared plant
                model, or a component's stable source ID.
        """
        return self.client.insert_graph(
            rdf_graph,
            format=format,
            replace=replace,
            source_id=source_id,
        )

    def insert_graph_file(
        self,
        path: str | Path,
        format: str | None = None,
        replace: bool = True,
        *,
        source_id: str,
    ) -> dict[str, Any]:
        """Read RDF from a file and insert it into an explicitly owned graph."""
        return self.client.insert_graph_file(
            path,
            format=format,
            replace=replace,
            source_id=source_id,
        )

    def correct_unit(self, target: "str | URIRef | Stream", unit: str | None, *,
                     relabel: bool = False) -> dict[str, Any]:
        """Correct the unit a stream's readings are read in; ``None`` clears it.

        ``target`` is a stream handle or reference URI, which corrects that
        stream alone, or a property URI, which corrects the unit of every
        stream that reads the property's unit. Stored values never change:
        a correction says how they are read, for their whole history and
        future readings. A stream with stored readings needs
        ``relabel=True``; without it ``UnitRelabelRequired`` is raised and
        nothing changes. An equivalent unit changes nothing.

        Transforms reading the stream recalculate where the conversion of
        their input changes. A driver that registers the stream again with
        another unit keeps collecting, and the correction stays; its status
        names the stream. To read values in another unit, convert at query
        time instead; to keep converted values, use a canonical transform.
        See ``docs/explanation/units.md``, "Correcting a unit".

        Returns ``changed``, ``target`` (the node written), ``streams``,
        ``before``, ``after`` and ``recorded`` (streams with stored readings).
        """
        node = target.stream_uri if isinstance(target, Stream) else str(target)
        return self.client.correct_unit(node, unit, relabel=relabel)

    def insert_metadata(self, uri: "str | URIRef | Stream", values: Mapping[str, Any], *,
                        relabel: bool = False) -> dict[str, Any]:
        """Attach metadata to one node (entity or measurement) by URI or CURIE.

        A stream handle from ``aq.stream()`` is accepted in place of the URI:
        the metadata is written on the property the stream is linked to.

        ``values`` is a plain map. A key that names a built-in attribute
        (``unit``, ``medium``, ``label``, ``type``, ...) is written with that
        attribute's predicate, text resolved to a URI. Any other key is a
        user attribute, nested dicts and lists flattened to dotted paths,
        that ``where``/``include``/``options``/``facets`` then accept, and
        ``aq.attr`` completes. Relations of the plant model (``entity``,
        ``measurement``, ...) are not written here::

            aq.insert_metadata("dpr:valve-1", {
                "last_cleaned": "03-12-1999",
                "product_info": {"manufacturer": "Siemens", "year": 2019},
                "tags": ["lab", "critical"],
            })
            aq.query().measurement().where(aq.attr.product_info.year >= 2015)

        Writing a key replaces its previous value; ``None`` removes it. Keys
        not mentioned stay. Metadata lives as long as the node does.

        ``unit`` on a measurement with streams is a unit correction (see
        ``correct_unit``): on a stream handle it corrects that stream alone,
        and streams with stored readings need ``relabel=True``. Check
        ``transform_reconciliation_error`` in the result for a failed refresh
        after a committed edit. Retry the correction to refresh again.
        """
        if isinstance(uri, Stream):
            return Stream(uri.stream_uri, self.client).insert_metadata(values, relabel=relabel)
        return self.client.insert_metadata({str(uri): values}, relabel=relabel)

    def sparql_update(self, update: str, *, source_id: str) -> dict[str, Any]:
        """Execute a SPARQL update against one explicitly owned data graph.

        Components with a fixed owner use their ``self.sparql_update`` helper
        instead of passing ``source_id`` themselves.
        """
        return self.client.sparql_update(update, source_id=source_id)

    def query(self) -> Query:
        """Create a new empty Query (the explore builder) bound to this instance."""
        return Query(client=self.client)

    @property
    def attr(self) -> AttrProxy:
        """Attribute paths for ``where``: ``aq.attr.unit``, ``aq.attr.product_info.year``.

        Bound to this server, so ``aq.attr.<TAB>`` lists the built-in
        attributes and those written with ``insert_metadata``, and an
        unknown name fails here rather than inside the query. Comparisons
        and ``&``/``|``/``~`` build the expressions ``Query.where`` takes.
        """
        return AttrProxy(self.client)

    def explore(self) -> Query:
        """Alias of :meth:`query`."""
        return self.query()

    def find_all_data(self, *, _class: Optional[str] = None, uri: str | URIRef | None = None) -> Query:
        """Every registered measurement point, as a :class:`Query`.

        Shorthand for ``acq.query().measurement(type=_class, uri=uri)``:
        ``_class`` restricts the points to a class (URI or free text) and
        ``uri`` pins the query to one point.
        """
        attrs = {"type": _class} if _class is not None else {}
        return self.query().measurement(uri=uri, **attrs)

    # ------------------------------------------------------------------
    # TIMESERIES API
    # ------------------------------------------------------------------

    def insert_timeseries(
        self,
        source_id: str,
        stream_name: str,
        rows: list[tuple[datetime, Any]],
        *,
        request_id: str | None = None,
        replace: bool = False,
        wait: float = 30,
        timeout: float = 60,
        retry_for: float = CAPACITY_RETRY_S,
    ) -> WriteResult:
        """Wait for source publication, or return on durable admission with wait=0.

        ``replace=True`` keeps exactly the supplied rows, removing readings at
        other timestamps; an empty replacement clears the stream. A replacement
        must fit in one request, with one slot reserved for the clear.
        timeout bounds the HTTP call. A transport failure leaves acceptance
        unknown; retry the same request ID and payload. A request the server
        refuses with 503 is resent for up to ``retry_for`` seconds.
        """
        return self.client.insert_timeseries(
            source_id=source_id,
            stream_name=stream_name,
            rows=rows,
            request_id=request_id,
            replace=replace,
            wait=wait, timeout=timeout, retry_for=retry_for,
        )

    def insert_timeseries_batch(self, source_id, streams, *, request_id=None, replace=(), wait=30,
                                timeout=60, retry_for=CAPACITY_RETRY_S) -> WriteResult:
        """Upsert ``{stream_name: rows}``; each stream named in ``replace`` holds
        exactly its supplied rows. Large inputs are split into requests of at
        most 10,000 rows, each atomic. Each replacement must fit in one
        request, including its clear."""
        result = self.client.insert_timeseries_batch(
            source_id, streams, request_id=request_id, replace=replace, wait=wait,
            timeout=timeout, retry_for=retry_for,
        )
        result["batches"] = len(result["receipts"])
        return result

    def insert_timeseries_arrow(
        self, source_id: str, table: "pa.Table", *, request_id: str | None = None,
        wait: float = 30, timeout: float = 60, retry_for: float = CAPACITY_RETRY_S,
    ) -> WriteResult:
        """Insert a ``(ts, stream_name, value)`` Arrow table. Tables of 260,000
        rows or more are split into requests in order, each atomic.

        Reuse ``request_id`` and the exact normalized payload on retry.
        Deduplication follows Escapement's bounded native retry window.
        A request the server refuses with 503 is resent for up to
        ``retry_for`` seconds.
        """
        return self.client.insert_timeseries_arrow(
            source_id, table, request_id=request_id, wait=wait, timeout=timeout,
            retry_for=retry_for,
        )

    def resolve_property_metadata(
        self, fields: dict[str, Any], min_score: float = 0.6
    ) -> dict[str, str | None]:
        """Resolve the semantic metadata of a single point/property.

        ``fields`` maps known semantic field names to a raw value::

            aq.resolve_property_metadata({
                "unit": "gal/min",
                "quantity_kind": "flow rate",
                "medium": "water",
            })
            # -> {"unit": "http://qudt.org/vocab/unit/GAL_US-PER-MIN",
            #     "quantity_kind": ".../quantitykind/VolumeFlowRate",
            #     "medium": "https://watermetadata.org/ontology/watr#Water"}

        The field name *is* the role — no ``kind`` to supply, no label, no
        tuple. Recognised fields (``unit``, ``quantity_kind``, ``medium``,
        ``substance``) resolve against their vocabulary; any other field is
        resolved across all kinds. Related fields reinforce each other (a
        quantity kind disambiguates an ambiguous unit and vice versa).
        Values that already look like URIs / ``URIRef`` / ``None`` pass
        through. Returns ``{field: uri-or-None}``.

        This is the preferred entry point for drivers and stream
        registration. For arbitrary labels and explicit kinds use
        :meth:`AcquiriumClient.resolve` directly.
        """
        return self.client.resolve_property_metadata(fields, min_score=min_score)


    def graph_version(self) -> int:
        """Return the server's current source-data generation."""
        return self.client.graph_version()

    def graph_status(self) -> dict[str, int | bool]:
        """Return source and derived-query cache generations from the server."""
        return self.client.graph_status()

    def validate_graph(self) -> dict[str, str | bool]:
        """Validate all registered deployment data against ontology shapes."""
        return self.client.validate_graph()

    def reference_uri(self, source_id: str, stream_name: str) -> URIRef:
        """Return the canonical Acquirium reference URI for ``(source_id, stream_name)``."""
        return compute_stream_uri(source_id, stream_name)

    def stream(
        self,
        source: str | URIRef | None = None,
        name: str | None = None,
        *,
        uri: str | URIRef | None = None,
    ) -> Stream:
        """Return a handle for one stored stream.

        Use ``client.stream(source="lab", name="flow")`` for a named stream
        or ``client.stream(uri=stream_uri)`` for a stream URI. A single
        positional argument is also accepted as a URI.
        """
        if uri is not None:
            if source is not None or name is not None:
                raise TypeError("stream() takes either uri or source and name")
            return Stream(str(uri), self.client)
        if source is None:
            raise TypeError("stream() requires a URI or a source and name")
        stream_uri = compute_stream_uri(str(source), name) if name is not None else source
        return Stream(str(stream_uri), self.client, _name=name)

    def read(self, streams: Iterable[Stream], *, shape: str = "long", start=None, end=None,
             limit=None, order="asc", view="canonical", epoch=None, after=None) -> pl.DataFrame:
        """Read stream handles at one snapshot, with inclusive bounds and a per-stream limit.

        Long rows keep time, stream_uri, number and text. Wide rows align
        exact timestamps and leave missing samples null. A mixed stream
        gets an additional text column. No interpolation or aggregation.
        """
        if shape not in ("long", "wide"):
            raise ValueError("shape must be 'long' or 'wide'")
        after = read_sequence(after, self.client.base_url)
        names = {}
        for stream in streams:
            if not isinstance(stream, Stream):
                raise TypeError("read expects a collection of Stream handles")
            if stream._client is not None and stream._client.base_url != self.client.base_url:
                raise ValueError("cannot read a stream from another server")
            if stream._after is not None:
                after = max(after or 0, stream._after)
            names[stream.stream_uri] = stream._name or stream.stream_uri
        if not names:
            raise ValueError("read requires at least one stream")
        from acquirium.Client.streams import inclusive_bounds
        rows = self.client.timeseries_df_many(
            list(names), **inclusive_bounds(start, end), value_mode="typed",
            limit=limit, order=order, view=view, epoch=epoch, after=after,
        ).rename({"ts": "time", "uri": "stream_uri"})
        if shape == "long":
            return rows
        from acquirium.Client.data_object import wide_readings
        return wide_readings(rows, names, order)

    def point(self, uri: str) -> Point:
        """Return a lightweight semantic point handle for experiment variables."""
        return Point(uri)

    def resolve(self, text: str, *, kind: str | None = None, min_score: float = 0.6) -> Point:
        """Resolve vocabulary text to an ontology concept for experiment metadata.

        Free text searches the ontology indexes. Use plant queries to discover
        modeled property instances, then pass their URIs to ``point()``.
        """
        # Keep text matching at the boundary. Persisted variable metadata is
        # always the resolved URI, never an ambiguous natural-language string.
        uri = self.client.resolve(text, kind=kind, top_k=1, min_score=min_score)
        if uri is None:
            raise ValueError(f"could not resolve graph resource {text!r}")
        return Point(str(uri))

    def register_streams(
        self,
        streams: Iterable[dict[str, Any]],
    ) -> dict[str, Any]:
        """Declare one or more streams' semantic metadata in one graph insert.

        Each stream item is a dictionary with these commonly used keys:

        - ``property_uri``: optional semantic URI. When provided, the property is
          linked to the stream. When omitted, Acquirium generates a property
          for the stream and marks it ``is_disconnected``. Registering the
          stream again with a ``property_uri`` connects it: the generated
          property is replaced, and its metadata moves to ``property_uri``
          (see :meth:`AcquiriumClient.register_streams` for the rules).
        - ``source_id`` and ``stream_name``: source-local stream identity. When
          both are present, Acquirium mints the canonical reference URI and
          writes ``acq:sourceId``, ``acq:refName``, and ``ref:storedAt`` on it.
        - ``label``: optional ``rdfs:label`` written on ``property_uri``.
        - ``data_source``: optional datasource marker written on the point.
        - ``properties``: optional mapping of predicate URIRefs to values,
          written on the reference node (or ``property_uri`` when no ref node exists).

        Plain strings for ``unit``/``quantity_kind``/``medium``/``substance``
        are resolved jointly per stream via :meth:`resolve_property_metadata`;
        URI / URIRef / None values pass through.

        Drivers should still insert rows with ``insert_timeseries_arrow`` using
        the same ``source_id`` and source-local ``stream_name``. Acquirium resolves
        those inserts to the same canonical stream URI internally.
        """
        return self.client.register_streams(streams)

    def scopes(self, transform: Transform | CanonicalTransform | str, *, ready_only=False) -> list[str]:
        """Resolve scopes for a local proposal or an installed name.

        With ready_only, omit missing and ambiguous input bindings. A paused,
        failed or backfilling calculation may still have ready bindings.
        """
        from acquirium.simulation import proposal_for

        if not isinstance(transform, str):
            transform = proposal_for(self.client, transform).to_dict()
        return self.client.transform_scopes(transform, ready_only)

    def simulate(self, transform: Transform | CanonicalTransform, *, scope=None, start=None, end=None, ranges=None,
                 parameters=None, compare: bool | str = False) -> dict[str, pl.DataFrame]:
        """Calculate one scope locally against a single read-only server snapshot.

        Omit scope only for a unique match. As for recompute, ranges select
        anchors. Each window gets its whole input span. Parameter overrides
        apply after scope defaults, just for this call. Returns one Polars
        frame per port. With compare=True or an installed name, include
        stored values from the same snapshot and classify differences by
        timestamp. Warn about incomplete history without waiting for it.
        Stops at the first calculation error.
        """
        from acquirium.simulation import stored
        return stored(self.client, transform, scope, parameters, select_ranges(ranges, start, end), compare)

    def preview(self, *declarations: Transform | CanonicalTransform) -> TransformPreview:
        """Report what installing ``declarations`` beside the installed transforms would do.

        Nothing is installed: transforms are deployed only by listing them in
        the configuration's ``[[transforms]]`` entries and running ``acquirium
        reload``. Each report lists every instance, including those waiting
        for a match or with an ambiguous input, what each input matched and
        the stage it reads, the binding changes from the installed version,
        and the windows its installation would recompute. Reports come in
        the order the declarations were given.

        Each instance's ``work`` gives the change and every reason for it,
        the time ranges it recalculates (``calculate``) and those whose
        stored results it removes (``retract``), upper bounds on the work,
        and for an instance downstream of a change, the upstream instances
        that change (``affected_by``). Its ``changes`` hold old and new
        parameter and activity-bound values; the report's ``fields`` and
        ``code`` hold the transform-wide ones and the changed definitions.
        See ``docs/reference/transforms/deploying.md``, "Previewing a
        change". Print the preview for the full impact, including downstream
        work. Access all the underlying reports via ``preview.reports``.
        """
        for declaration in declarations:
            if not isinstance(declaration, (Transform, CanonicalTransform)):
                raise TypeError(
                    f"expected aq.Transform and aq.CanonicalTransform instances, not {type(declaration).__name__}"
                )
        # Resolve text in queries declared with aq.Query(), as the server will.
        # The server orders them by what each reads.
        result = self.client.preview_transforms([bind_queries(declaration, self.client).to_dict()
                                                 for declaration in declarations])
        return TransformPreview(declarations, result["transforms"])

    def preview_recompute(self, name: str, scopes: Iterable[str] | None = None,
                          ranges: Iterable[tuple] | None = None, *, start=None, end=None) -> RecomputePreview:
        """What :meth:`recompute` would do now. Changes nothing.

        The result has ``transform``, ``ranges``, ``base`` (the epoch it was
        counted at), ``windows`` (the total) and ``expect``, and per scope in
        ``instances``:

        - ``requested`` and ``effective``: the ranges merged, and cut to the
          instance's activity bounds;
        - ``skipped``: why nothing would be recomputed (it has failed, or
          the ranges miss its bounds), or ``None``;
        - ``reevaluated`` and ``windows``: the ranges of windows built now
          that would be evaluated again, and at most how many;
        - ``pending`` and ``pending_windows``: those already due (being
          built, or in another recomputation), evaluated once for all;
        - ``input_rows`` and ``output_rows``: at most how many stored rows
          those windows read, and how many output rows they own;
        - ``sequential``: whether the transform reads its own output, so
          that evaluation carries on past the ranges while results change;
        - ``downstream``: the transforms and scopes reading it, at any
          depth, which are evaluated only where what they read changes;
        - ``within_limits``: whether the work fits one evaluation pass.

        ::

            preview = aq.preview_recompute("building-pca-score", start=start, end=end)
            print(preview)
            preview.run().wait()
        """
        report = self.client.preview_recompute(name, scopes, select_ranges(ranges, start, end))
        return RecomputePreview(self.client, report)

    def recompute(self, name: str, scopes: Iterable[str] | None = None,
                  ranges: Iterable[tuple] | None = None, *, start=None, end=None, request_id: str | None = None,
                  expect: dict | None = None) -> Recomputation:
        """Evaluate transform ``name`` again over ``ranges``, whether or not
        its inputs changed, after its code or environment changed outside
        the configuration, say. Returns a :class:`Recomputation` with
        ``status()`` and ``wait(timeout=)``.

        ``scopes`` picks instances, all of them when left out. ``ranges``
        are ``(start, end)`` pairs of datetimes, ISO strings or nanoseconds,
        start included and end excluded, either ``None`` for no bound; left
        out, all history. Ranges are merged and cut to each instance's
        activity bounds. Readers downstream are evaluated where outputs
        change, and a transform reading its own output carries on past the
        ranges while its results change.

        Refused: an unknown transform or scope, an empty list of ranges, a
        range whose end is not after its start, and a single instance that
        has failed (retry it with :meth:`retry_engine`, which resumes its
        work). A failed instance among others is skipped and reported.
        Pass a preview's ``expect`` to refuse a request that no longer
        matches it: ``RecomputeSelectionMismatch`` when the request asks for
        another transform, scopes or ranges than the preview showed,
        ``RecomputeTargetChanged`` when an instance it named was removed or
        replaced under the same name, even by an identical one,
        ``RecomputePreviewStale``,
        carrying a fresh preview, when the graph or the plan otherwise
        changed. Resending with the same ``request_id`` returns the same
        request.
        """
        return self.client.recompute(name, scopes, select_ranges(ranges, start, end),
                                     request_id=request_id, expect=expect)

    def recomputation(self, request_id: str) -> Recomputation:
        """The :class:`Recomputation` admitted under ``request_id``, from any
        client and after restarts, to follow or wait for."""
        return self.client.recomputation(request_id)

    # ------------------------------------------------------------------
    # STREAM DELETION
    # ------------------------------------------------------------------

    def reload(self, *, dry_run: bool = False, allow_replacement: bool = False) -> dict[str, Any]:
        """Reload configured transforms and actors, or preview with ``dry_run``.

        A receipt means the plan is pending and actor setup has been deferred.
        After publication, inspect ``result["actors"]["failed"]`` for individual
        setup failures. Retry to start those actors while keeping healthy ones.
        Moving a declaration requires explicit approval with
        ``allow_replacement=True`` after reviewing the preview conflicts.
        Output registrations can survive a failed plan installation.
        The result remains a dictionary. After installation use
        ``result.wait()`` for affected calculations or
        ``result.transforms[name].wait()`` for all scopes of one transform.
        """
        from .observations import Deployment

        report = self.client.reload(dry_run=dry_run, allow_replacement=allow_replacement)
        return report if dry_run else Deployment(self.client, report)

    def wait(self, receipt: Write | Iterable[Write], *, timeout=30, built=False) -> dict[str, Any]:
        """Wait for one receipt, a write result or an iterable of either.

        One timeout covers the entire collection. Return the latest snapshot
        after live evaluation, including eligible builds when built=True.
        An empty collection returns the current snapshot without waiting.
        """
        return self.client.wait(receipt, timeout=timeout, built=built)

    def hold_file_import(self, holder):
        """Defer the sealing of old readings while a file driver sends a backlog."""
        return self.client.hold_file_import(holder)

    def release_file_import(self, holder):
        """End the deferral that ``hold_file_import`` began for ``holder``."""
        return self.client.release_file_import(holder)

    def engine_status(self):
        return self.client.engine_status()

    def engine_snapshot(self):
        return self.client.engine_snapshot()

    def retry_engine(self):
        """Retry failed soft sensors after repairing their code or environment."""
        return self.client.retry_engine()

    def delete_timeseries(self, source_id, stream_name, timestamps, *, request_id=None, wait=30, timeout=60,
                          retry_for=CAPACITY_RETRY_S) -> Receipt:
        return self.client.delete_timeseries(source_id, stream_name, timestamps, request_id=request_id,
                                             wait=wait, timeout=timeout, retry_for=retry_for)

    def status(self, *, verbose: bool = False):
        """Sample progress and issues. Include versions, settings and memory with verbose=True."""
        from acquirium.operations import status
        return status(self.client, verbose=verbose)

    @property
    def drivers(self):
        """Read the current driver handles keyed by supervised name."""
        from .observations import drivers
        return drivers(self.client)


    def freshness(self, streams, *, view="canonical"):
        """Read event time and age for selected Stream objects or URIs at one snapshot."""
        from .streams import freshness
        return freshness(self.client, streams, view)


    def pause(self, name: str, *, wait: bool | float = False) -> dict[str, Any]:
        """Stop evaluating transform ``name``, every scope of it, until
        :meth:`resume`. Returns ``{"transform", "state", "since"}`` once the
        pause is applied and stored: ``state`` is ``"pausing"`` while work
        that was evaluating it publishes, then ``"paused"``; ``since`` is
        the epoch that paused it.

        ``wait=True`` returns only once it is ``"paused"``; a number waits
        at most that many seconds. Writes go on being accepted while
        paused. The transform's scopes fall behind, and transforms reading
        it wait behind it, as :meth:`list_transforms` shows. Reloads,
        redefinitions and new scopes keep the pause, and so does a server
        restart; removing the transform from the configuration ends it.
        Pausing a paused transform changes nothing. An unknown transform is
        refused.

        ::

            aq.pause("PCAScore", wait=True)
            ...  # maintenance on what it reads
            aq.resume("PCAScore")
        """
        return self.client.pause(name, wait=wait)


    def resume(self, name: str) -> dict[str, Any]:
        """Evaluate a paused transform again, from where it stopped through
        every write made meanwhile, and its readers after it. Returns once
        the resume is applied, without waiting for that work. Resuming a
        running transform changes nothing."""
        return self.client.resume(name)


    def list_transforms(self) -> dict[str, Any]:
        """One name-following handle per installed transform at this observation."""
        from .observations import handles
        return handles(self.client, self.client.list_transforms()["transforms"])

    def inspect_transform(self, name: str, *, status=None, scope=None) -> dict[str, Any]:
        """One installed transform's status, declaration, and instances: each
        one's scope, what its inputs matched, its output streams, and any failure."""
        return self.client.inspect_transform(name, status=status, scope=scope)

    # ------------------------------------------------------------------
    # STREAM DELETION
    # ------------------------------------------------------------------

    def preview_stream_deletion(self, stream: str | None = None, *, source_id: str | None = None,
                                stream_name: str | None = None) -> dict[str, Any]:
        """What deleting one source stream would do. Changes nothing.

        Name the stream with ``source_id`` and ``stream_name``, or with
        ``stream``: its reference URI, a point URI linked only to it, or a
        stream name that only one stream has (an ambiguous name is refused
        with the sources to choose from). The result has:

        - ``stream``: source, name, reference URI and Escapement ``engine_id``;
        - ``readings``: ``row_count``, ``earliest`` and ``latest``;
        - ``graph``: the triples that would go, and each linked point with
          whether it is removed or kept (and what keeps it);
        - ``canonical``: replacement stages that read through the stream;
        - ``transforms``: per affected transform, its binding changes,
          instances left waiting for an input, and the anchor ranges it
          would ``calculate`` and ``retract`` (as ``preview_transforms``);
        - ``drivers``: running drivers that report the stream's source;
        - ``expect``: what ``delete_stream(expect=...)`` checks.

        ::

            preview = aq.preview_stream_deletion(source_id="lab", stream_name="temp-01")
            aq.delete_stream(source_id="lab", stream_name="temp-01", expect=preview["expect"])
        """
        return self.client.preview_stream_deletion(stream, source_id=source_id, stream_name=stream_name)

    def delete_stream(self, stream: str | None = None, *, source_id: str | None = None,
                      stream_name: str | None = None, request_id: str | None = None,
                      expect: dict | None = None) -> dict[str, Any]:
        """Delete one source stream: its registration and its readings.

        Current queries lose the old stream. Retained snapshots keep their
        readings. A producer can register the name again as soon as deletion
        finishes. To keep it absent, stop collecting that channel first.
        Dependent transforms rebind, wait for inputs or lose outputs.

        An installed actor output, transform output or experiment stream is refused, naming
        its owner; nothing changes. Pass a preview's ``expect`` to refuse a
        deletion of anything other than what the preview showed: a changed
        graph or plan raises ``DeletionPreviewStale`` with a fresh
        ``preview``, another stream under the name ``StreamIdentityChanged``.
        Resending with the same nonempty ``request_id`` returns the same record,
        even if the first call joined a deletion under another ID. Use
        a fresh ID to delete a later registration.

        Returns the deletion record, ``status`` ``"deleted"``. A step that
        cannot finish raises ``StreamDeletionFailed`` with the record; the
        stream stays blocked, and calling this again resumes it.
        """
        record = self.client.delete_stream(stream, source_id=source_id, stream_name=stream_name,
                                           request_id=request_id, expect=expect)
        if record["status"] == "failed":
            raise StreamDeletionFailed(record)
        return record

    def deleted_streams(self, source_id: str | None = None) -> list[dict[str, Any]]:
        """Return deletion history. A name may have been registered again."""
        return self.client.deleted_streams(source_id)["streams"]

    # ------------------------------------------------------------------
    # LOGGING API (plant-level convenience methods)
    # ------------------------------------------------------------------

    def insert_log(
        self,
        message: str,
        log_time: str | datetime | None = None,
        observation_start: str | datetime | None = None,
        observation_end: str | datetime | None = None,
    ) -> dict:
        """Insert a plant-level log entry (no specific property URI needed).

        Args:
            message: The log message.
            log_time: Timestamp of the log entry (ISO 8601 string or datetime).
                Defaults to now.
            observation_start: Optional observation period start.
            observation_end: Optional observation period end.
        """
        return self.client.insert_log(
            log_time=_dt_to_iso(log_time),
            log_message=message,
            observation_start=_dt_to_iso(observation_start),
            observation_end=_dt_to_iso(observation_end),
        )

    def read_logs(
        self,
        log_time_start: str | datetime | None = None,
        log_time_end: str | datetime | None = None,
        observation_start: str | datetime | None = None,
        observation_end: str | datetime | None = None,
    ) -> "pl.DataFrame":
        """Read plant-level log entries (no query/object needed).

        Returns a list of LogEntry objects for the generic plant URI.
        """
        import polars as pl

        logs = self.client.query_logs(
            log_time_start=_dt_to_iso(log_time_start),
            log_time_end=_dt_to_iso(log_time_end),
            observation_start=_dt_to_iso(observation_start),
            observation_end=_dt_to_iso(observation_end),
        )
        if not logs:
            return pl.DataFrame({"property_uri": [], "message": [], "log_time": [], "observation_start": [], "observation_end": []})
        frames = [log.to_dict() for log in logs]
        schema = {
            "property_uri": pl.Utf8,
            "message": pl.Utf8,
            "log_time": pl.Datetime(time_zone="UTC"),
            "observation_start": pl.Datetime(time_zone="UTC"),
            "observation_end": pl.Datetime(time_zone="UTC"),
        }
        return pl.concat([pl.DataFrame(f, schema=schema) for f in frames], how="vertical").sort("log_time")

    def delete_logs(self) -> dict:
        """Delete all plant-level log entries."""
        return self.client.delete_logs()

    # ------------------------------------------------------------------
    # SPARQL / GRAPH UTILITIES
    # ------------------------------------------------------------------

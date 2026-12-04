from __future__ import annotations

import uuid
from contextlib import nullcontext
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
import os
import logging
from threading import Lock
import pyoxigraph as ox
from time import perf_counter
from rdflib import Graph, URIRef, Literal, RDF, RDFS, SKOS
from rdflib.namespace import NamespaceManager
from acquirium.Storage import (
    OxigraphGraphStore,
    TimeseriesStore,
    create_timeseries_store,
)
from acquirium.Storage.graph_store import select_values
from acquirium.Storage.graph_registry import METADATA_SOURCE_ID
from acquirium.Storage.publication.types import PublicationReceipt, PublicationRequest, PublicationStore
from acquirium.Storage.values import UNDECLARED_VALUE_KIND, stored_value_kind
from acquirium.Experiments import ExperimentStore
from acquirium.internals.qudt_units import QUDTUnitConverter
from acquirium.Server.config import OntologySource
from acquirium.internals.models import LogEntry, Order, TimeIntervalModel, compute_stream_uri
from acquirium.internals.internals_namespaces import *

from typing import TYPE_CHECKING, Any, Iterable

if TYPE_CHECKING:
    import pyarrow as pa
    import polars as pl
import shutil
from acquirium.TextMatch.embedding_matcher import DEFAULT_MODEL, EmbeddingMatcher
from acquirium.TextMatch.graph_concepts import GraphConcepts
from acquirium.TextMatch.qudt_store import QUDTStore
from acquirium.TextMatch.resolver import ConceptResolver
from acquirium.TextMatch.unit_key import UnitKeyIndex

from acquirium.internals._log import timed_debug

logger = logging.getLogger("acquirium.manager")

DEFAULT_DATA_DIR = Path(".acquirium")
DEFAULT_DB_NAME = "acquirium"
RECREATE_WARNING = (
    "SERVER STARTED WITH recreate=True. Existing Acquirium data will be erased now. "
    "Restarting this server with recreate=True will erase data again."
)


def pick_convertible_pair(from_candidates, to_candidates, are_compatible):
    """Best-ranked compatible (from, to) pair from rank-ordered URI lists.

    Minimizes the summed candidate ranks (ties favor the from side);
    returns ``None`` when no pair is compatible.
    """
    best = None
    for i, a in enumerate(from_candidates):
        for j, b in enumerate(to_candidates):
            if best is not None and i + j >= best[0]:
                continue
            if are_compatible(a, b):
                best = (i + j, a, b)
    return (best[1], best[2]) if best else None


def _wipe_dir_contents(base: Path) -> None:
    base.mkdir(parents=True, exist_ok=True)
    for p in base.iterdir():
        if p.is_dir():
            shutil.rmtree(p)
        else:
            p.unlink()



@dataclass
class Manager:
    timeseries_store: TimeseriesStore
    graph_store: OxigraphGraphStore
    publication: PublicationStore
    qudt_converter: QUDTUnitConverter | None = None
    backend: str = "timescale"

    def __init__(
        self,
        data_dir: str | Path | None = None,
        *,
        pg_dsn: str | None = None,
        duckdb_path: str | Path | None = None,
        timeseries_backend: str = "duckdb",
        graph_path: str | Path | None = None,
        ontoenv_root: str | Path | None = None,
        ontology_sources: list["OntologySource"] | None = None,
        qudt_graph: Graph | None = None,
        qudt_converter: QUDTUnitConverter | None = None,
        recreate: bool = False,
        exact_only: bool = False,
    ):
        if not logging.getLogger().handlers:
            from acquirium.internals._log import configure_logging
            configure_logging()
        start = perf_counter()
        logger.debug(
            "Manager.__init__: backend=%s data_dir=%s recreate=%s",
            timeseries_backend, data_dir, recreate,
        )

        base = Path(data_dir) if data_dir is not None else DEFAULT_DATA_DIR
        if recreate:
            logger.warning(RECREATE_WARNING)
            if base.exists():
                _wipe_dir_contents(base)
                print(f"Deleted data directory contents: {base}")
        base.mkdir(parents=True, exist_ok=True)
        graph_path = Path(graph_path) if graph_path is not None else base / ".oxigraph"
        ontoenv_root = Path(ontoenv_root) if ontoenv_root is not None else base

        _backend = timeseries_backend.lower()
        with timed_debug(logger, "Manager.__init__: timeseries backend setup (%s)", _backend):
            if _backend == "duckdb":
                timeseries_store: TimeseriesStore = create_timeseries_store(
                    "duckdb", duckdb_path=duckdb_path or (base / "timeseries.duckdb"), recreate=recreate
                )
            elif _backend == "timescale":
                effective_dsn = pg_dsn or os.getenv("PG_DSN")
                if not effective_dsn:
                    raise ValueError("PG_DSN required for the timescale backend. Set pg_dsn or PG_DSN.")
                timeseries_store = create_timeseries_store(
                    "timescale", pg_dsn=effective_dsn, recreate=recreate
                )
            else:
                raise ValueError("timeseries_backend must be 'duckdb' or 'timescale'")
            from acquirium.Storage.publication.revision import RevisionPublisher
            publication: PublicationStore = RevisionPublisher(timeseries_store)

        # Caller-supplied converter or graph wins; otherwise the converter
        # is built lazily in _ensure_qudt_converter from the QUDT unit
        # named graph that ontoenv loads at startup — no separate file
        # read or eager initialization needed.
        converter = qudt_converter
        if converter is None and qudt_graph is not None:
            converter = QUDTUnitConverter(qudt_graph)

        with timed_debug(logger, "Manager.__init__: OxigraphGraphStore setup"):
            graph = OxigraphGraphStore(
                store_path=graph_path,
                env_root=ontoenv_root,
                extra_ontology_sources=ontology_sources,
            )

        self.timeseries_store = timeseries_store
        self.timescale = timeseries_store
        self.graph_store = graph
        self.publication = publication
        self.experiments = ExperimentStore(
            timeseries_store, graph_store=graph, resolve=self._resolve_experiment_metadata,
        )
        from acquirium.Materialization.runtime import Materializer
        self.materializer = Materializer(timeseries_store, graph,
            query_resolver=self.resolve_text, record_resolver=self.resolve_record,
            unit_converter=self._ensure_qudt_converter)
        # Published graph revision seen by the last stream-ref resync. It gates
        # the expensive rebuild in _registered_value_kind so repeated writes to
        # an unregistered ref do not each trigger a full inferred-graph rebuild.
        self._refs_synced_revision = None
        self.qudt_converter = converter
        self.backend = _backend

        self.data_dir = base

        # exact_only builds the same indexes over the same concepts but
        # never embeds them: resolution keeps working on exact names, units
        # and symbols with no model to download, and nothing is written
        # under embedding_cache/. See EmbeddingMatcher.
        self.exact_only = exact_only

        _emb_model = os.getenv("ACQUIRIUM_EMBEDDING_MODEL", DEFAULT_MODEL)

        # Persist the downloaded embedding model under the data dir so it
        # survives OS temp-dir purges (fastembed defaults to $TMPDIR). A
        # pre-warmed cache (e.g. baked into the Docker image) can be pointed
        # at with FASTEMBED_CACHE_PATH.
        _model_cache = Path(
            os.getenv("FASTEMBED_CACHE_PATH") or base / "embedding_cache" / "models"
        )

        # Dual matchers: graph (class/predicate) and QUDT (unit/quantity_kind)
        self._graph_matcher = EmbeddingMatcher(
            model_name=_emb_model,
            cache_dir=base / "embedding_cache" / "graph",
            model_cache_dir=_model_cache,
            exact_only=exact_only,
            name="graph",
        )
        self._qudt_matcher = EmbeddingMatcher(
            model_name=_emb_model,
            cache_dir=base / "embedding_cache" / "qudt",
            model_cache_dir=_model_cache,
            exact_only=exact_only,
            name="qudt",
        )

        # Units by typed expression; built with the QUDT index, no model needed.
        self._unit_key_index: UnitKeyIndex | None = None

        # Single normalization façade, sharing the lazily-built converter.
        self._concept_resolver = ConceptResolver(
            graph_matcher=self._graph_matcher,
            qudt_matcher=self._qudt_matcher,
            converter_provider=self._ensure_qudt_converter,
            unit_keys_provider=lambda: self._unit_key_index,
        )

        # Kept for backward compat — points to graph matcher
        self.embedding_matcher = self._graph_matcher

        # Embedding index status tracking
        self._registration_lock = Lock()
        self._embedding_status_lock = Lock()
        self._embedding_status: dict[str, dict[str, Any]] = {
            "graph": {"state": "idle", "concepts": 0, "surfaces": 0, "error": None, "last_built": None, "duration_s": None},
            "qudt":  {"state": "idle", "concepts": 0, "surfaces": 0, "error": None, "last_built": None, "duration_s": None},
        }

        # Embedding corpus is the static ontoenv vocabularies; build once.
        with timed_debug(logger, "Manager.__init__: _build_embedding_indexes"):
            self._build_embedding_indexes()
        logger.debug("Manager.__init__: complete in %.2fs", perf_counter() - start)

    
    @classmethod
    def from_env(cls) -> Manager:
        _backend = os.getenv("ACQUIRIUM_TIMESERIES_BACKEND", "duckdb").lower()
        _data_dir = os.getenv("ACQUIRIUM_DATA_DIR")
        # Ontology sources are read directly from acquirium.toml —
        # ACQUIRIUM_CONFIG points at it. Keeps the environment-variable
        # surface small.
        from acquirium.Server.config import load_ontology_config

        ont_cfg = load_ontology_config()
        return cls(
            data_dir=_data_dir,
            pg_dsn=os.getenv("PG_DSN"),
            duckdb_path=os.getenv("ACQUIRIUM_DUCKDB_PATH"),
            timeseries_backend=_backend,
            graph_path=os.getenv("ACQUIRIUM_GRAPH_PATH"),
            ontoenv_root=os.getenv("ACQUIRIUM_ONTOENV_ROOT"),
            ontology_sources=list(ont_cfg.sources) or None,
            recreate=os.getenv("ACQUIRIUM_RECREATE", "false").lower() == "true",
            exact_only=os.getenv("ACQUIRIUM_EXACT_ONLY", "false").lower() == "true",
        )

    def _sync_stream_refs_from_graph(self) -> int:
        """Sync the streams reference table from Acquirium-managed timeseries refs.

        Matches every Acquirium-managed reference node:
            ?ref_node  acq:sourceId  ?source_id ;
                       acq:refName   ?stream_name .
        If a semantic point links to the reference with ``ref:hasExternalReference``,
        ``property_uri`` is stored too. Standalone source-local references are
        recorded with a null ``property_uri``.
        The reference-node URI is the canonical stream identity and should be
        equal to ``compute_stream_uri(source_id, stream_name)``. We upsert into the
        streams table using the graph's actual reference URI as its canonical
        identity. The timeseries table maps that URI to an integer stream_id.
        References without sourceId/refName are skipped; drivers are responsible
        for ingesting external data into managed streams.
        """
        q = f"""
        SELECT ?point ?ref_node ?source_id ?stream_name ?value_kind
        WHERE {{
          ?ref_node <{ACQUIRIUM_SOURCE_ID}> ?source_id .
          ?ref_node <{ACQUIRIUM_REF_NAME}> ?stream_name .
          OPTIONAL {{ ?ref_node <{ACQUIRIUM_VALUE_KIND}> ?value_kind . }}
          OPTIONAL {{ ?point <{HAS_EXTERNAL_REFERENCE}> ?ref_node . }}
        }}
        """
        # Stream registrations may be completed by ontology rules, so query the
        # fresh inferred deployment graph with shapes rather than only asserted
        # source data. The graph store coalesces concurrent rebuilds.
        with timed_debug(logger, "_sync_stream_refs_from_graph: SPARQL"):
            res = self.graph_store.sparql_query(
                q,
                include_dependencies=True,
                wait_for_fresh=True,
            )
        rows = res.get("rows", [])
        logger.debug("_sync_stream_refs_from_graph: %d candidate rows", len(rows))
        # Validate every row first, then hand the whole batch to the store in one
        # statement. Upserting row by row costs a round trip each, which grows with
        # the graph: ~3.6s for 1000 refs versus ~16ms batched.
        refs: list[tuple[str | None, str, str, URIRef, str | None]] = []
        for property_uri, ref_node, source_id, stream_name, value_kind in rows:
            try:
                sid = str(source_id).strip('"')
                rn  = str(stream_name).strip('"')
                expected = compute_stream_uri(sid, rn)
                actual = URIRef(str(ref_node))
                if actual != expected:
                    raise ValueError(
                        f"Managed reference URI mismatch for point {property_uri}: "
                        f"graph has {actual}, expected {expected} from "
                        f"source_id={sid!r}, stream_name={rn!r}"
                    )
                point = str(property_uri) if property_uri is not None else None
                refs.append((
                    point,
                    sid,
                    rn,
                    actual,
                    # None when the stream declared no kind; the store then
                    # keeps the kind it has, which may be inferred from data.
                    str(value_kind).strip('"') if value_kind is not None else None,
                ))
            except Exception:
                logger.warning("Failed to ensure stream ref %s / %s → %s", property_uri, source_id, stream_name, exc_info=True)
                raise
        count = len(self.timeseries_store.ensure_stream_refs(refs)) if refs else 0
        if count:
            logger.info("Synced %d stream ref(s) from graph", count)
        return count

    # ----- Embedding index methods -----

    def _extract_concepts_for_embedding(self, iris: list[str]) -> list[dict[str, Any]]:
        """Extract class / predicate / substance / process / role concepts.

        The queries run over an in-memory Oxigraph copy of the union of the
        ontology graphs named by *iris* (water + s223; imports not followed).
        :class:`GraphConcepts` holds the queries and builds the concept dicts.
        Unit / quantity_kind concepts come separately via :class:`QUDTStore`.
        """
        concepts: list[dict[str, Any]] = []
        with timed_debug(logger, "graph embedding: copy %s", iris):
            vocabulary = self.graph_store.copy_graphs(iris)

        for kind in GraphConcepts.KINDS:
            try:
                with timed_debug(logger, "extract %s concepts (SPARQL)", kind):
                    rows = select_values(vocabulary, GraphConcepts.concept_query(kind), iris)
                logger.debug("extract %s: %d raw rows", kind, len(rows))
                concepts += GraphConcepts.extract_concepts(rows, kind)
            except Exception:
                logger.warning("Failed to extract %s concepts", kind, exc_info=True)

        GraphConcepts.add_initialisms(concepts)
        logger.debug("_extract_concepts_for_embedding: %d total concepts", len(concepts))
        return concepts

    def _update_embedding_status(self, index: str, **kwargs: Any) -> None:
        """Update the embedding status for a given index (thread-safe)."""
        with self._embedding_status_lock:
            self._embedding_status[index].update(kwargs)

    def _mark_index_ready(
        self, index: str, concepts: list[dict[str, Any]], t0: float
    ) -> None:
        """Record an index as ready with concept/surface counts and timing."""
        self._update_embedding_status(
            index, state="ready", concepts=len(concepts),
            surfaces=sum(len(c.get("surfaces", [])) for c in concepts),
            last_built=datetime.now().isoformat(),
            duration_s=round(perf_counter() - t0, 2), error=None,
        )

    def _build_embedding_indexes(self) -> None:
        """Build both embedding indexes once from the static ontoenv graphs.

        graph matcher <- water + s223 vocabularies (class / predicate /
        substance / process / role); qudt matcher <- the QUDT unit + quantity_kind
        vocabularies. Both are queried in Oxigraph by graph IRI (owl:imports
        not followed); no inserted data is embedded.

        Runs the same way in exact-only mode — same concepts, same counts —
        the matchers just index the surfaces without embedding them.
        """
        from acquirium._ontologies import (
            WATER_IRI, S223_IRI, QUDT_UNIT_IRI, QUDT_QK_IRI,
        )

        self._update_embedding_status("graph", state="building")
        t0 = perf_counter()
        try:
            concepts = self._extract_concepts_for_embedding([WATER_IRI, S223_IRI])
            if concepts:
                with timed_debug(logger, "graph embedding: build_index n=%d", len(concepts)):
                    self._graph_matcher.build_index(concepts)
            self._mark_index_ready("graph", concepts, t0)
            logger.info(
                "Graph embedding index: %d concepts (water+s223)", len(concepts)
            )
        except Exception as exc:
            self._update_embedding_status("graph", state="error", error=str(exc))
            logger.warning("Failed to build graph embedding index", exc_info=True)

        self._update_embedding_status("qudt", state="building")
        t0 = perf_counter()
        try:
            qc: list[dict[str, Any]] = []
            for iri, rdf_type in (
                (QUDT_UNIT_IRI, str(QUDT.Unit)),
                (QUDT_QK_IRI, str(QUDT.QuantityKind)),
            ):
                with timed_debug(logger, "qudt embedding: extract %s concepts", rdf_type):
                    rows = self.graph_store.select_in_graphs(
                        QUDTStore.concept_query(rdf_type), [iri]
                    )
                    qc += QUDTStore.extract_concepts(rows, rdf_type)
            logger.debug("qudt embedding: %d total concepts", len(qc))
            self._unit_key_index = UnitKeyIndex([c for c in qc if c["kind"] == "unit"])
            if qc:
                with timed_debug(logger, "qudt embedding: build_index n=%d", len(qc)):
                    self._qudt_matcher.build_index(qc)
            self._mark_index_ready("qudt", qc, t0)
            logger.info("QUDT embedding index: %d concepts", len(qc))
        except Exception as exc:
            self._update_embedding_status("qudt", state="error", error=str(exc))
            logger.warning("Failed to build QUDT embedding index", exc_info=True)

    def _resolve_experiment_metadata(self, text: str, kind: str) -> str | None:
        hits = self.resolve_text(text, kind=kind, top_k=1, min_score=0.4)
        return hits[0]["uri"] if hits else None

    def resolve_text(
        self,
        text: str,
        kind: str | None = None,
        top_k: int = 5,
        min_score: float = 0.5,
        context: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Resolve natural language text to ontology URIs.

        Thin delegation to :class:`ConceptResolver`, which owns the full
        resolution policy (data-graph + QUDT matchers, deterministic unit
        converter tier, context rerank). Conversion is a separate concern and
        still goes through ``QUDTUnitConverter`` directly
        (:meth:`resolve_unit_info` / :meth:`get_conversion_factors`).

        Example::

            # asset-type label from an equipment register row
            resolve_text("sedimentation tank", kind="class", top_k=2)
            # -> [{"uri": "https://watermetadata.org/ontology/watr#SedimentationTank",
            #      "kind": "class", "score": 1.0,
            #      "match_stage": "exact", ...}, ...]
        """
        results = self._concept_resolver.resolve(
            text, kind=kind, top_k=top_k, min_score=min_score, context=context
        )
        return [asdict(r) for r in results]

    def resolve_record(
        self,
        fields: dict[str, tuple[str, str | None]],
        top_k: int = 5,
        min_score: float = 0.5,
    ) -> dict[str, list[dict[str, Any]]]:
        """Jointly resolve a record's fields.

        Thin delegation to :meth:`ConceptResolver.resolve_record`: related
        fields (e.g. unit and its quantity kind) reinforce each other so a
        confident sibling disambiguates an ambiguous one.

        ``fields`` keys are caller-chosen labels echoed back unchanged in
        the result; the resolver never reads them. Resolution is driven by
        the ``(text, kind)`` tuple. The example keys below are styled as a
        historian export's column headers only to look like a real source.

        Example::

            resolve_record({"FIT-101.EU":  ("gal/min", "unit"),
                            "FIT-101.QTY": ("flow rate", "quantity_kind")})
            # -> {"FIT-101.EU":  [{"uri": ".../unit/GAL_US-PER-MIN", ...}, ...],
            #     "FIT-101.QTY": [{"uri": ".../quantitykind/VolumeFlowRate",
            #                      ...}, ...]}
        """
        resolved = self._concept_resolver.resolve_record(
            fields, top_k=top_k, min_score=min_score
        )
        return {name: [asdict(r) for r in rs] for name, rs in resolved.items()}

    ###########################################
    #################### API ###############
    ###########################################

    def graph_version(self) -> int:
        """Return the store-owned source-data generation."""
        return int(self.graph_status()["source_version"])

    def graph_status(self) -> dict[str, int | bool]:
        """Return source and derived-query generation status.

        Queued experiment writes are published first, so the version covers
        every committed write. Clients cache attribute discovery by version;
        a version that missed queued runs would keep their new keys unknown.
        """
        self.experiments.publish_queued_metadata()
        return self.graph_store.graph_status()

    def insert_graph(
        self,
        rdf_graph: str,
        format: str = "turtle",
        replace: bool = True,
        *,
        source_id: str,
    ) -> None:
        """
        Insert RDF graph into one explicitly owned deployment data graph.

        The embedding indexes cover the bundled ontologies only, so an insert
        does not rebuild them.

        Args:
            :param rdf_graph: An `xml.sax.xmlreader.InputSource`, file-like object,
            `pathlib.Path` like object, or string. In the case of a string the string
            is the location of the source.
            format: Format of the RDF data [turtle | n3 | xml | trix]
            replace: If True, replaces the selected graph. If False, appends to it.
            source_id: Data-graph owner. Use ``"plant"`` for the shared plant
                model, or a component's stable source ID.
        """

        if isinstance(rdf_graph, Path):
            rdf_graph = rdf_graph.read_text()
        elif isinstance(rdf_graph, str):
            p = Path(rdf_graph)
            try:
                if p.is_file():
                    rdf_graph = p.read_text()
            except OSError:
                pass

        try:
            with timed_debug(logger, "insert_graph format=%s replace=%s", format, replace):
                owned_metadata = source_id in {METADATA_SOURCE_ID, "experiments"} or source_id.startswith("experiment/")
                with self.experiments.metadata.edit() if owned_metadata else nullcontext():
                    graph_uri = self.graph_store.source_graph_uri(source_id)
                    self.graph_store.insert_graph(
                        rdf_graph,
                        format=format,
                        replace=replace,
                        graph_uri=graph_uri,
                    )
            logging.info("acquirium: inserted graph into store")
            with timed_debug(logger, "insert_graph: _sync_stream_refs_from_graph"):
                self._sync_stream_refs_from_graph()
            self._record_materialization_graph_revision()
            # Embedding corpus is the static ontoenv vocabularies, not
            # inserted data — no per-insert reindex. Stream-reference sync
            # below requires a fresh inferred view; concurrent callers share
            # its single-flight rebuild.
        except Exception as e:
            logging.error("acquirium: failed to insert graph: %s", e)
            raise

    def _record_materialization_graph_revision(self) -> None:
        """A graph change invalidates only the compiled in-memory plan."""
        self.materializer._graph_revision = -1

    def recover_materialization_state(self) -> None:
        """Recompile deployed bindings; pending rows are rediscovered by revision."""
        self.materializer.refresh()

    def deploy_app(self, deployment) -> dict[str, Any]:
        """Persist and compile one durable app deployment."""
        self.materializer.deploy(deployment)
        self.materializer.refresh()
        return {"name": deployment.name, "status": "deployed"}

    def remove_app(self, name: str) -> dict[str, Any]:
        self.materializer.remove(name)
        return {"name": name, "status": "removed"}

    def check_app(self, deployment, limit: int | None = None,
                  search_path: str | None = None) -> dict[str, Any]:
        """Dry-run an app against stored data; nothing is written."""
        return self.materializer.check(deployment, limit=limit, search_path=search_path)

    def run_materialization_once(self) -> bool:
        """Run at most one coherent batch for every currently compiled binding."""
        return self.materializer.run_once()

    def timeseries_batch(
        self,
        uri: str,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
        order: Order = "asc",
        batch_size: int = 50_000,
        value_mode: str = "default",
    ) :
        """
        Retrieve time series data for a given property URI within an optional time range.

        Returns:
            An iterator that yields batches of time series data as Arrow RecordBatches.
        """
        storage_key = self.timeseries_store.resolve_storage_key(uri)
        logger.debug(
            "timeseries_batch uri=%s storage_key=%s start=%s end=%s limit=%s",
            uri, storage_key, start, end, limit,
        )
        return self.timeseries_store.timeseries(
            stream_uri=storage_key,
            start=start,
            end=end,
            limit=limit,
            order=order,
            batch_size=batch_size,
            value_mode=value_mode,
        )

    def timeseries_info_batch(self, uris: list[str]) -> dict:
        """Fetch stats for multiple stream or property URIs."""
        if not uris:
            return {}
        uri_to_key = self.timeseries_store.resolve_storage_keys(uris)
        key_to_uri = {v: k for k, v in uri_to_key.items()}
        raw = self.timeseries_store.timeseries_info_batch(list(key_to_uri.keys()))
        return {key_to_uri[k]: v for k, v in raw.items()}

    def timeseries_exists_batch(self, uris: list[str]) -> list[str]:
        """The stream or property URIs among ``uris`` that have any row."""
        if not uris:
            return []
        uri_to_key = self.timeseries_store.resolve_storage_keys(uris)
        key_to_uri = {v: k for k, v in uri_to_key.items()}
        found = self.timeseries_store.timeseries_exists_batch(list(key_to_uri.keys()))
        return sorted(key_to_uri[k] for k in found)

    @staticmethod
    def _sparql_value(value: Any) -> str | None:
        if value is None:
            return None
        return str(value).strip('"')

    def publish(
        self, mutations: "pa.Table", *, publication_id: str | None = None
    ) -> PublicationReceipt:
        """Atomically publish canonical upserts under a request identifier.

        Driver ingestion goes through this revision-writing path. A fresh UUID
        is assigned when the caller supplies no ``publication_id``. The
        current revision publisher does not persist receipts or deduplicate a
        retry that reuses an identifier; row upserts remain idempotent by
        ``(stream_uri, timestamp)``.
        """
        pub_id = publication_id or str(uuid.uuid4())
        receipt = self.publication.publish(PublicationRequest(pub_id, mutations))
        return self._after_canonical_publish(receipt)

    def _after_canonical_publish(self, receipt: PublicationReceipt) -> PublicationReceipt:
        """Writes need no durable notification: revisions are scanned by workers."""
        return receipt

    @staticmethod
    def _empty_receipt(publication_id: str | None) -> PublicationReceipt:
        return PublicationReceipt(
            publication_id=publication_id or str(uuid.uuid4()),
            payload_hash="", row_count=0, versions={},
        )

    @staticmethod
    def _mutation_table(df: "Any", *, operation: str = "upsert") -> "pa.Table":
        """Split ``value``/``value_kind`` columns and tag every row with
        *operation*, producing a table matching MUTATION_SCHEMA's column set."""
        import polars as pl
        from acquirium.Storage.values import prepare_value_columns

        split = prepare_value_columns(df)
        return (
            split.with_columns(pl.lit(operation).alias("operation"))
            .select(["operation", "stream_uri", "ts", "numeric_value", "text_value"])
            .to_arrow()
        )

    def insert_timeseries(
        self,
        *,
        source_id: str,
        stream_name: str,
        rows: list[tuple[datetime, Any]],
        property_uri: str | None = None,
        replace: bool = False,
        publication_id: str | None = None,
    ) -> PublicationReceipt:
        import polars as pl
        from acquirium.Storage.values import typed_value_series

        stream_uri = str(compute_stream_uri(source_id, stream_name))
        kinds = self._registered_value_kinds([stream_uri])
        logger.debug(
            "insert_timeseries source=%s stream_name=%s rows=%d kind=%s replace=%s",
            source_id, stream_name, len(rows), kinds[stream_uri], replace,
        )
        n = len(rows)
        if n == 0 and not replace:
            return self._empty_receipt(publication_id)
        df = self._with_value_kinds(pl.DataFrame(
            {
                "stream_uri": pl.Series("stream_uri", [stream_uri] * n, dtype=pl.Utf8),
                "ts": pl.Series("ts", [ts for ts, _ in rows], dtype=pl.Datetime("us", "UTC")),
                "value": typed_value_series([v for _, v in rows]),
            }
        ), kinds)
        if replace:
            request = PublicationRequest(publication_id or str(uuid.uuid4()), self._mutation_table(df))
            return self._after_canonical_publish(self.publication.replace(request, stream_uri))
        return self.publish(self._mutation_table(df), publication_id=publication_id)

    def insert_timeseries_batch(
        self,
        source_id: str,
        streams: dict[str, list[tuple[datetime, Any]]],
        *,
        publication_id: str | None = None,
    ) -> PublicationReceipt:
        """Publish multiple source-local streams as one atomic mutation set."""
        import polars as pl

        stream_uris: list[str] = []
        timestamps: list[datetime] = []
        values: list[Any] = []
        with timed_debug(logger, "insert_timeseries_batch source=%s streams=%d", source_id, len(streams)):
            for stream_name, stream_rows in streams.items():
                stream_uri = str(compute_stream_uri(source_id, stream_name))
                for ts, value in stream_rows:
                    stream_uris.append(stream_uri)
                    timestamps.append(ts)
                    values.append(value)
        kinds = self._registered_value_kinds(
            str(compute_stream_uri(source_id, stream_name)) for stream_name in streams
        )
        logger.debug(
            "insert_timeseries_batch source=%s built %d total rows across %d streams",
            source_id, len(stream_uris), len(streams),
        )
        if not stream_uris:
            return self._empty_receipt(publication_id)

        from acquirium.Storage.values import typed_value_series

        df = self._with_value_kinds(pl.DataFrame(
            {
                "stream_uri": pl.Series("stream_uri", stream_uris, dtype=pl.Utf8),
                "ts": pl.Series("ts", timestamps, dtype=pl.Datetime("us", "UTC")),
                "value": typed_value_series(values),
            }
        ), kinds)
        # Unit-level callers can supply only the storage seam. Production
        # managers publish through the revision store created at startup.
        if not hasattr(self, "publication"):
            return self.timeseries_store.bulk_insert_polars(df)
        return self.publish(self._mutation_table(df), publication_id=publication_id)

    def insert_timeseries_arrow(
        self, source_id: str, table: "pa.Table", *, publication_id: str | None = None
    ) -> PublicationReceipt:
        """Publish a melted (ts, stream_name, value) Arrow table as one atomic mutation set."""
        import polars as pl

        logger.debug("insert_timeseries_arrow source=%s arrow_rows=%d", source_id, len(table))
        if len(table) == 0:
            return self._empty_receipt(publication_id)
        df = pl.from_arrow(table)
        stream_count = df["stream_name"].n_unique()
        logger.info(
            "acquirium: insert_timeseries_arrow received %d row(s) across %d stream(s) for source_id=%s",
            len(df),
            stream_count,
            source_id,
        )
        stream_uri_map = {
            name: str(compute_stream_uri(source_id, name)) for name in df["stream_name"].unique().to_list()
        }
        kinds = self._registered_value_kinds(stream_uri_map.values())
        logger.debug("insert_timeseries_arrow source=%s unique_streams=%d", source_id, len(stream_uri_map))
        df = self._with_value_kinds(
            df.with_columns(pl.col("stream_name").replace(stream_uri_map).alias("stream_uri"))
            .select(["stream_uri", "ts", "value"]),
            kinds,
        )
        if not hasattr(self, "publication"):
            return self.timeseries_store.bulk_insert_polars(df)
        receipt = self.publish(self._mutation_table(df), publication_id=publication_id)
        logger.info(
            "acquirium: insert_timeseries_arrow wrote %d row(s) for source_id=%s",
            receipt.row_count,
            source_id,
        )
        return receipt

    def delete_timeseries(
        self,
        stream_uri: str,
        *,
        timestamps: list[datetime] | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        publication_id: str | None = None,
    ) -> PublicationReceipt:
        """Deletion is intentionally unsupported in v1: the incremental
        materializer has no tombstone write path. Kept as an explicit,
        documented rejection so the API surface fails fast and clearly."""
        raise ValueError("deletion is not supported by incremental materialization")

    def _with_value_kinds(self, df: "pl.DataFrame", kinds: dict[str, str]) -> "pl.DataFrame":
        """Add the ``value_kind`` column each row of *df* is written with.

        A stream that declared no kind becomes numeric when it receives its
        first numeric value. Until then its values are written as text.
        """
        import polars as pl
        from acquirium.Storage.values import streams_with_numeric_values

        undeclared = [uri for uri, kind in kinds.items() if kind == UNDECLARED_VALUE_KIND]
        if undeclared:
            numeric = streams_with_numeric_values(
                df.filter(pl.col("stream_uri").is_in(undeclared))
            )
            if numeric:
                self.timeseries_store.mark_streams_numeric(sorted(numeric))
            kinds = {
                **kinds,
                **{uri: "numeric" if uri in numeric else "text" for uri in undeclared},
            }
        return df.with_columns(
            pl.col("stream_uri").replace_strict(kinds, return_dtype=pl.Utf8).alias("value_kind")
        )

    def _registered_value_kind(self, stream_uri: str) -> str:
        return self._registered_value_kinds([stream_uri])[stream_uri]

    def _registered_value_kinds(self, stream_uris: Iterable[str]) -> dict[str, str]:
        """Stored value kind of every stream in *stream_uris*; one store query per call.

        The kind is ``"numeric"``, ``"text"`` or ``"undeclared"``.

        Graph writes and Arrow ingestion may be issued back-to-back by a
        client. Ensure the derived stream registry has observed the graph
        write before rejecting the first data batch. The resync rebuilds the
        inferred graph, so only run it when the graph actually advanced since
        the last sync; otherwise repeated writes to an unregistered ref would
        each pay the full rebuild cost.
        """
        wanted = list(dict.fromkeys(stream_uris))
        kinds = self.timeseries_store.stream_value_kinds(wanted)
        missing = [uri for uri in wanted if uri not in kinds]
        if missing:
            published = int(self.graph_store.graph_status()["published_version"])
            if published != self._refs_synced_revision:
                self._sync_stream_refs_from_graph()
                self._refs_synced_revision = published
            kinds.update(self.timeseries_store.stream_value_kinds(missing))
            missing = [uri for uri in wanted if uri not in kinds]
        if missing:
            raise ValueError(f"stream {missing[0]} is not registered")
        return {uri: stored_value_kind(kinds[uri]) for uri in wanted}

    def insert_log(self, log_message: LogEntry):
        logger.debug("insert_log property_uri=%s ts=%s", log_message.property_uri, log_message.timestamp)
        self.timeseries_store.insert_log(log_message)
        G = Graph()
        log_uri = URIRef(f"{str(log_message.property_uri)}_log")
        G.add((URIRef(log_message.property_uri), HAS_LOG, log_uri))
        G.add((log_uri, RDF.type, LOGBOOK))
        # Log writes still change the store-owned graph version, but no
        # manager-local counter needs to be maintained.
        self.graph_store.insert_graph(
            G,
            format="turtle",
            replace=False,
            graph_uri=self.graph_store.acquirium_graph_uri,
        )


    def query_logs(
        self,
        property_uri: str,
        log_time_interval: TimeIntervalModel | None = None,
        obs_time_interval: TimeIntervalModel | None = None
    ) -> list[LogEntry]:
        """
        Query log entries for a given property URI within an optional time interval.

        Args:
            property_uri: The URI of the time series point.
            log_time_interval: Optional TimeIntervalModel object specifying start and end times for log entries.
            obs_time_interval: Optional TimeIntervalModel object specifying start and end times for observation entries.

        Returns:
            A list of LogEntry objects.
        """
        return self.timeseries_store.query_logs(
            property_uri=property_uri,
            log_time_interval=log_time_interval,
            obs_time_interval=obs_time_interval
        )

    def delete_logs(self, property_uri: str) -> bool:
        """
        Delete all log entries for a given property URI.

        Args:
            property_uri: The URI of the time series point.
        """
        if not self.timeseries_store.delete_logs(property_uri):
            logger.warning("Failed to delete log entries for point %s from database", property_uri)
            return False
        logger.info("Deleted all log entries for point %s from database", property_uri)
        # Optionally, remove log references from the graph
        q = f"""
        DELETE WHERE {{
          <{property_uri}> <{HAS_LOG}> ?log .
          ?log a <{LOGBOOK}> .
        }}
        """
        result = self.graph_store.sparql_update(
            q,
            graph_uri=self.graph_store.acquirium_graph_uri,
        )
        logger.info("Deleted all log references for point %s from graph", property_uri)
        return True

    def sparql_update(self, update: str, source_id: str) -> dict[str, Any]:
        """Execute a SPARQL UPDATE against one explicitly owned data graph.

        It lets a component remove exactly the triples it registered without
        granting updates to ontology graphs.
        """
        owned_metadata = source_id in {METADATA_SOURCE_ID, "experiments"} or source_id.startswith("experiment/")
        with self.experiments.metadata.edit() if owned_metadata else nullcontext():
            graph_uri = self.graph_store.source_graph_uri(source_id)
            result = self.graph_store.sparql_update(update, graph_uri=graph_uri)
        self._sync_stream_refs_from_graph()
        self._record_materialization_graph_revision()
        return result

    def register_streams(self, streams) -> dict[str, Any]:
        """Plan the entire batch, apply its writes, and make references visible to ingest."""
        from acquirium.registration import Registrar

        # Hold the lock across planning and writing so two registrations of
        # the same point cannot both validate against its previous metadata.
        with self._registration_lock:
            registrar = Registrar(self)
            writes = registrar.register_streams(streams)
            for operation, source_id, text in writes:
                graph_uri = self.graph_store.source_graph_uri(source_id)
                owned_metadata = source_id in {METADATA_SOURCE_ID, "experiments"} or source_id.startswith("experiment/")
                with self.experiments.metadata.edit() if owned_metadata else nullcontext():
                    if operation == "insert":
                        self.graph_store.insert_graph(text, format="turtle", graph_uri=graph_uri)
                    else:
                        self.graph_store.sparql_update(text, graph_uri=graph_uri)
            if writes:
                self._sync_stream_refs_from_graph()
                self._record_materialization_graph_revision()
            return {"warnings": registrar.warnings}

    def validate_graph(self) -> dict[str, str | bool]:
        """Validate all registered deployment data against ontology shapes."""
        return self.graph_store.validate()

    def sparql_dict(
        self,
        query: str,
        include_dependencies: bool = True,
        *,
        wait_for_fresh: bool = False,
    ) -> dict[str, Any]:
        """
        Execute a SPARQL query against the graph store and return results in dict format.

        Args:
            query: The SPARQL query string.
            include_dependencies: Whether to include imported
                ontology/shape triples included.
            wait_for_fresh: Wait for the latest graph mutation to be inferred.
                The default returns the last complete published graph while a
                coalesced rebuild runs in the background.

        Returns:
            A dictionary containing the query results.
            {"cols": [...], "rows": [...]}
        """
        logger.debug("sparql_dict dependencies=%s len=%d", include_dependencies, len(query))
        self.experiments.publish_queued_metadata()
        return self.graph_store.sparql_query(
            query,
            include_dependencies=include_dependencies,
            wait_for_fresh=wait_for_fresh,
        )

    def sparql_json(
        self,
        query: str,
        include_dependencies: bool = True,
        *,
        wait_for_fresh: bool = False,
    ) -> bytes | None:
        """Return native SPARQL JSON for SELECT queries when available."""
        logger.debug("sparql_json dependencies=%s len=%d", include_dependencies, len(query))
        self.experiments.publish_queued_metadata()
        return self.graph_store.sparql_query_json(
            query,
            include_dependencies=include_dependencies,
            wait_for_fresh=wait_for_fresh,
        )

    def sparql_serialized(
        self,
        query: str,
        include_dependencies: bool = True,
        *,
        wait_for_fresh: bool = False,
        results_format: ox.QueryResultsFormat,
        graph_format: ox.RdfFormat,
    ) -> tuple[bytes, str]:
        """Return a SPARQL Protocol response body from the derived query view."""
        self.experiments.publish_queued_metadata()
        return self.graph_store.sparql_query_serialized(
            query,
            include_dependencies=include_dependencies,
            wait_for_fresh=wait_for_fresh,
            results_format=results_format,
            graph_format=graph_format,
        )

    def namespace_manager(self) -> NamespaceManager :
        """
        Get the RDFLib NamespaceManager from the graph store.

        Returns:
            An RDFLib NamespaceManager instance.
        """
        return self.graph_store.namespace_manager()

    def embedding_status(self) -> dict[str, Any]:
        """Return the current state of each concept index.

        The top-level ``semantic`` key says whether the indexes carry
        embeddings; when ``False`` (exact-only mode) they still build and
        report ``"ready"``, but answer exact matches only.
        """
        with self._embedding_status_lock:
            status: dict[str, Any] = {
                k: dict(v) for k, v in self._embedding_status.items()
            }
        status["semantic"] = not self.exact_only
        return status

    # -------------------- Unit conversion --------------------

    def _ensure_qudt_converter(self) -> QUDTUnitConverter:
        """Lazily initialize the QUDT converter from the in-store QUDT graph.

        Pulling the QUDT unit graph through ontoenv (rather than re-reading
        the bundled TTL) means a user-supplied override at the QUDT unit
        IRI in ``[ontologies] sources`` is honored automatically: the
        converter sees whatever graph ontoenv currently has registered
        at that IRI, bundled or replaced.
        """
        if self.qudt_converter is not None:
            return self.qudt_converter
        from acquirium._ontologies import QUDT_UNIT_IRI

        qudt_graph = self.graph_store.named_graph(QUDT_UNIT_IRI)
        self.qudt_converter = QUDTUnitConverter(qudt_graph)
        logger.info(
            "Lazily loaded QUDTUnitConverter from ontoenv graph %s (%d triples)",
            QUDT_UNIT_IRI, len(qudt_graph),
        )
        return self.qudt_converter

    def resolve_conversion_info(
        self,
        from_unit: str,
        to_unit: str,
        top_k: int = 5,
        min_score: float = 0.5,
    ) -> dict[str, Any]:
        """Resolve a from/to unit pair to a *convertible* match plus factors.

        Each side may be a URI (pinned) or free text — text goes through the
        full resolver cascade, and the best-ranked candidate pair that is
        actually compatible for conversion wins. This closes the gap between
        the lenient text resolver (which may top-rank a non-convertible
        near-match) and the strict converter (which rejects anything but
        exact symbols/labels).

        Example::

            resolve_conversion_info("mg/l", "grams per liter")
            # -> {"from": {...MilliGM-PER-L...}, "to": {...GM-PER-L...},
            #     "factors": {"from_multiplier": ..., "to_uri": ..., ...}}
        """
        converter = self._ensure_qudt_converter()

        def candidates(identifier: str, side: str) -> list[str]:
            s = str(identifier)
            if s.startswith(("http://", "https://", "urn:")):
                return [s]
            uris = [m["uri"] for m in self.resolve_text(
                s, kind="unit", top_k=top_k, min_score=min_score)]
            if not uris:
                raise ValueError(f"could not resolve {side} unit {identifier!r}")
            return uris

        from_cands = candidates(from_unit, "from")
        to_cands = candidates(to_unit, "to")

        def compat(a: str, b: str) -> bool:
            try:
                return converter.are_compatible(a, b)
            except Exception:
                return False

        pair = pick_convertible_pair(from_cands, to_cands, compat)
        if pair is None:
            raise ValueError(
                f"no convertible pair among the matches for {from_unit!r} -> {to_unit!r} "
                f"(from candidates: {from_cands}, to candidates: {to_cands})"
            )
        return {
            "from": self.resolve_unit_info(pair[0]),
            "to": self.resolve_unit_info(pair[1]),
            "factors": self.get_conversion_factors(pair[0], pair[1]),
        }

    def resolve_unit_info(self, identifier: str) -> dict[str, Any]:
        """Resolve a unit identifier to its QUDT metadata (deterministic).

        Example::

            # engineering-unit string off a flow meter tag
            resolve_unit_info("gal/min")
            # -> {"uri": "http://qudt.org/vocab/unit/GAL_US-PER-MIN",
            #     "label": "US Gallon per Minute", "symbol": "gal/min",
            #     "quantity_kind": ".../quantitykind/VolumeFlowRate",
            #     "multiplier": 6.30901964e-05, "offset": 0.0}
        """
        converter = self._ensure_qudt_converter()
        unit_def = converter.resolve_unit(identifier)
        return {
            "uri": str(unit_def.uri),
            "label": unit_def.label,
            "symbol": unit_def.symbol,
            "quantity_kind": str(unit_def.quantity_kind) if unit_def.quantity_kind else None,
            "multiplier": unit_def.multiplier,
            "offset": unit_def.offset,
        }

    def get_conversion_factors(self, from_unit: str, to_unit: str) -> dict[str, Any]:
        """Return pre-computed conversion factors between two units.

        The client can apply: result = ((value + src_offset) * src_mult / tgt_mult) - tgt_offset
        """
        converter = self._ensure_qudt_converter()
        src = converter.resolve_unit(from_unit)
        tgt = converter.resolve_unit(to_unit)
        compatible = converter._check_compatible(src, tgt)
        return {
            "from_uri": str(src.uri),
            "to_uri": str(tgt.uri),
            "from_multiplier": src.multiplier,
            "from_offset": src.offset,
            "to_multiplier": tgt.multiplier,
            "to_offset": tgt.offset,
            "compatible": compatible,
        }

    def close(self) -> None:
        """Release every owned resource; one component failing must not leak the rest.

        Each step is isolated so a component that raises during shutdown (for
        example a Ray executor killed after its runtime is gone) cannot skip
        the stores that still need closing.
        """
        logger.debug("Manager.close: shutting down")
        steps = [
            ("materializer", getattr(self, "materializer", None)),
            ("publication store", self.publication),
            ("timeseries store", self.timeseries_store),
            ("graph store", self.graph_store),
        ]
        for label, component in steps:
            close = getattr(component, "close", None)
            if not callable(close):
                continue
            try:
                close()
            except Exception:
                logger.exception("Manager.close: failed to close %s", label)
        logger.debug("Manager.close: done")

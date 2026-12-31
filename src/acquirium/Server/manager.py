from __future__ import annotations

import gc
from hashlib import sha256
import json
import uuid
from contextlib import nullcontext
from functools import partial, wraps
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
import os
import logging
from threading import Lock, RLock
import pyoxigraph as ox
from time import perf_counter
from rdflib import Graph, RDF, URIRef
from rdflib.namespace import NamespaceManager
from acquirium.Storage.graph_store import OxigraphGraphStore

from acquirium.core import Core, IngestResult, frame_batches
from acquirium.reductions import Changes, reduce_streams
from acquirium.Server.pause import Pauses
from acquirium.Server.deletion import Deletions
from acquirium.Storage.stream_lifecycle import StreamLifecycle, UnregisteredStream
from acquirium.transforms import Transforms, output_point
from acquirium.Storage.graph_store import select_values, update_inserted_terms
from acquirium.Storage.graph_registry import DERIVED_SOURCE_PREFIX, EXPERIMENT_SOURCE_PREFIX, METADATA_SOURCE_ID
from acquirium.Storage.ledger import open_ledger
from acquirium.Storage.logbook import Logbook
from acquirium.Storage.values import normalize_value_kind, normalize_value_mode, typed_value_series
from acquirium.Experiments import ExperimentStore
from acquirium.ExperimentSamples import EscapementSamples
from acquirium.internals.atomic_file import canonical_json
from acquirium.internals.qudt_units import QUDTUnitConverter
from acquirium.Server.config import OntologySource, check_storage_paths
from acquirium.internals.models import LogEntry, TimeIntervalModel, compute_stream_uri
from acquirium.internals.internals_namespaces import *

from typing import Any
import shutil
from acquirium.TextMatch.embedding_matcher import DEFAULT_MODEL, EmbeddingMatcher
from acquirium.TextMatch.graph_concepts import GraphConcepts
from acquirium.TextMatch.qudt_store import QUDTStore
from acquirium.TextMatch.resolver import ConceptResolver
from acquirium.TextMatch.unit_key import UnitKeyIndex

from acquirium.internals._log import StartupProgress, insert_phases, timed_debug

logger = logging.getLogger("acquirium.manager")

DEFAULT_DATA_DIR = Path(".acquirium")
_EMPTY_CATALOG = {key: {} for key in ("points", "kinds", "raw_units", "canonical", "raw", "units")}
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



def semantic_update(method):
    """Serialize graph edits, then compile the committed graph outside the edit lock."""
    @wraps(method)
    def update(self, *args, **kwargs):
        with self.transforms.lock:
            result = method(self, *args, **kwargs)
        return {**result, **self.transforms.reconcile()}
    return update


class Manager:
    qudt_converter: QUDTUnitConverter | None = None

    def __init__(
        self,
        data_dir: str | Path | None = None,
        *,
        engine_path: str | Path | None = None,
        experiments_path: str | Path | None = None,
        live_workers: int = 2,
        build_workers: int | None = None,
        max_pending_requests: int = 100_000,
        duckdb_memory_limit: str | int | None = None,
        drain_timeout: float | None = 10,
        graph_path: str | Path | None = None,
        ontoenv_root: str | Path | None = None,
        ontology_sources: list["OntologySource"] | None = None,
        qudt_graph: Graph | None = None,
        qudt_converter: QUDTUnitConverter | None = None,
        recreate: bool = False,
        exact_only: bool = False,
        startup: StartupProgress | None = None,
    ):
        if not logging.getLogger().handlers:
            from acquirium.internals._log import configure_logging
            configure_logging()
        phase = startup.phase if startup is not None else partial(timed_debug, logger)

        base = Path(data_dir) if data_dir is not None else DEFAULT_DATA_DIR
        target = engine_path or base / "escapement"
        check_storage_paths(base, target)
        if type(live_workers) is not int or live_workers <= 0:
            raise ValueError("live_workers must be a positive integer")
        # Omit unset options so the engine inherits the live pool size for builds.
        engine_overrides: dict[str, int | str] = {}
        if duckdb_memory_limit is not None:
            engine_overrides["memory_limit"] = duckdb_memory_limit
        if build_workers is not None:
            if type(build_workers) is not int or build_workers <= 0:
                raise ValueError("build_workers must be a positive integer")
            engine_overrides["build_workers"] = build_workers
        self.resources = {
            "live_workers": {"value": live_workers, "default": live_workers == 2},
            "build_workers": {"value": build_workers or live_workers, "default": build_workers is None},
            "duckdb_memory_limit": {"value": duckdb_memory_limit, "default": duckdb_memory_limit is None},
            "max_pending_requests": {"value": max_pending_requests, "default": max_pending_requests == 100_000},
        }
        if recreate:
            # Recreate erases the default directory before Engine.open can
            # reject an older layout. Check the catalog without starting a
            # writer, including when configuration now points elsewhere.
            import duckdb

            for directory in {base / "escapement", Path(target)}:
                catalog = directory / "catalog.duckdb"
                if catalog.exists():
                    with duckdb.connect(str(catalog), read_only=True) as db:
                        if db.execute("SELECT layout FROM store_state").fetchall() != [(11,)]:
                            raise ValueError(f"Legacy Acquirium storage at {directory}. Choose a fresh directory.")
            logger.warning(RECREATE_WARNING)
            if base.exists():
                _wipe_dir_contents(base)
                print(f"Deleted data directory contents: {base}")
        base.mkdir(parents=True, exist_ok=True)
        graph_path = Path(graph_path) if graph_path is not None else base / ".oxigraph"
        ontoenv_root = Path(ontoenv_root) if ontoenv_root is not None else base

        # Caller-supplied converter or graph wins; otherwise the converter
        # is built lazily in _ensure_qudt_converter from the QUDT unit
        # named graph that ontoenv loads at startup — no separate file
        # read or eager initialization needed.
        converter = qudt_converter
        if converter is None and qudt_graph is not None:
            converter = QUDTUnitConverter(qudt_graph)

        with phase("Opening the graph store and loading ontologies"):
            graph = OxigraphGraphStore(
                store_path=graph_path,
                env_root=ontoenv_root,
                extra_ontology_sources=ontology_sources,
            )

        self.graph_store = graph
        self.qudt_converter = converter
        self._refs_revision = -1
        # Single-flights the resync, so concurrent ingests that see the same
        # stale revision run one registration query between them.
        self._refs_lock = Lock()
        self._stream_refs = {}
        self._point_refs = {}
        self._stream_units = {}
        self._catalog_cache: dict[str, dict] = {}
        try:
            with phase("Opening the readings store and starting Escapement"):
                self.core = Core(
                    target,
                    workers=live_workers,
                    max_pending=max_pending_requests,
                    **engine_overrides,
                )
            # Transform installation and experiment metadata delivery share one
            # lock: delivery may reconcile transforms, while installation may edit metadata.
            semantic_lock = RLock()
            from acquirium.Server.recompute import Recomputations
            self.pauses = Pauses(self)
            self.recomputations = Recomputations(self)
            self.transforms = Transforms(
                self.core, graph, self._catalog_candidate,
                converter=self._ensure_qudt_converter, lock=semantic_lock,
                blocked=lambda: self.lifecycle.blocked(),
            )
            with phase("Opening the experiment and logbook ledger"):
                if experiments_path is None:
                    experiments_path = base / "experiments.duckdb"
                self.ledger = open_ledger(experiments_path, samples=EscapementSamples(self.core), recreate=recreate)
                # Loaded before the server accepts a request, so a deletion
                # interrupted by the last shutdown blocks its stream again
                # before any write or registration can reach it.
                self.lifecycle = StreamLifecycle(self.ledger)
                self.deletions = Deletions(self, ownership=base / "actor-outputs.json")
                self.logbook = Logbook(self.ledger)
                self._logbook_lock = Lock()
                self.experiments = ExperimentStore(
                    self.ledger, graph_store=graph, resolve=self._resolve_experiment_metadata,
                    metadata_lock=semantic_lock, on_metadata_published=self._refresh_experiment_transforms,
                    units_compatible=lambda a, b: self.get_conversion_factors(a, b)["compatible"],
                )
        except BaseException:
            if hasattr(self, "ledger"):
                self.ledger.close()
            if hasattr(self, "core"):
                self.core.close(drain=False)
            graph.close()
            raise

        self.data_dir = base
        self.drain_timeout = drain_timeout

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

        # Embedding index status tracking
        self._embedding_status_lock = Lock()
        self._embedding_status: dict[str, dict[str, Any]] = {
            "graph": {"state": "idle", "concepts": 0, "surfaces": 0, "error": None, "last_built": None, "duration_s": None},
            "qudt":  {"state": "idle", "concepts": 0, "surfaces": 0, "error": None, "last_built": None, "duration_s": None},
        }

        # Embedding corpus is the static ontoenv vocabularies; build once.
        try:
            mode = "exact-only" if exact_only else "with embeddings"
            with phase(f"Preparing text-matching indexes ({mode})"):
                self._build_embedding_indexes()
        except BaseException:
            self.close()
            raise

    
    @classmethod
    def from_env(cls, *, startup: StartupProgress | None = None) -> Manager:
        _data_dir = os.getenv("ACQUIRIUM_DATA_DIR")
        # Ontology sources are read directly from acquirium.toml —
        # ACQUIRIUM_CONFIG points at it. Keeps the environment-variable
        # surface small.
        from acquirium.Server.config import (
            check_removed_settings, load_active_config, load_ontology_config, positive_setting,
        )

        loaded = load_active_config()
        server = loaded.data.get("server", {})
        legacy = (
            server.get("duckdb_path") or server.get("pg_dsn")
            or str(server.get("timeseries_backend", "")).lower() == "timescale"
            or os.getenv("ACQUIRIUM_DUCKDB_PATH")
            or os.getenv("ACQUIRIUM_TIMESERIES_BACKEND", "").lower() == "timescale"
        )
        if legacy:
            raise ValueError(
                "Legacy DuckDB or TimescaleDB storage settings are still configured. "
                "Remove those settings and choose a fresh data directory and storage locations."
            )
        check_removed_settings(server)
        ont_cfg = load_ontology_config(loaded)
        return cls(
            data_dir=_data_dir,
            engine_path=os.getenv("ACQUIRIUM_ENGINE_PATH"),
            experiments_path=os.getenv("ACQUIRIUM_EXPERIMENTS_PATH"),
            live_workers=positive_setting("live_workers", os.getenv("ACQUIRIUM_LIVE_WORKERS")) or 2,
            build_workers=positive_setting("build_workers", os.getenv("ACQUIRIUM_BUILD_WORKERS")),
            max_pending_requests=int(os.getenv("ACQUIRIUM_MAX_PENDING_REQUESTS", "100000")),
            duckdb_memory_limit=os.getenv("ACQUIRIUM_DUCKDB_MEMORY_LIMIT"),
            drain_timeout=float(os.getenv("ACQUIRIUM_DRAIN_TIMEOUT", "10")),
            graph_path=os.getenv("ACQUIRIUM_GRAPH_PATH"),
            ontoenv_root=os.getenv("ACQUIRIUM_ONTOENV_ROOT"),
            ontology_sources=list(ont_cfg.sources) or None,
            recreate=os.getenv("ACQUIRIUM_RECREATE", "false").lower() == "true",
            exact_only=os.getenv("ACQUIRIUM_EXACT_ONLY", "false").lower() == "true",
            startup=startup,
        )

    def _sync_stream_refs_from_graph(self) -> int:
        """Rebuild the reference lookup from a fresh inferred RDF view."""
        q = f"""
        SELECT ?point ?ref_node ?source_id ?stream_name ?value_kind ?property_unit ?stream_unit
        WHERE {{
          ?ref_node <{ACQUIRIUM_SOURCE_ID}> ?source_id .
          ?ref_node <{ACQUIRIUM_REF_NAME}> ?stream_name .
          OPTIONAL {{ ?ref_node <{ACQUIRIUM_VALUE_KIND}> ?value_kind . }}
          OPTIONAL {{
            ?point <{HAS_EXTERNAL_REFERENCE}> ?ref_node .
            OPTIONAL {{ ?point <{HAS_UNIT}> ?property_unit . }}
          }}
          OPTIONAL {{ ?ref_node <{HAS_UNIT}> ?stream_unit . }}
        }}
        """
        # Read the revision first: a change landing during the query leaves
        # it behind, so the next check syncs again.
        revision = self.graph_store.graph_status()["source_version"]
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
        # Built aside and swapped in whole, so readers never see a partial map.
        stream_refs: dict[str, dict[str, str]] = {}
        point_refs: dict[str, set[str]] = {}
        stream_units = {}
        for property_uri, ref_node, source_id, stream_name, value_kind, property_unit, stream_unit in rows:
            sid, name, ref = str(source_id), str(stream_name), str(ref_node)
            expected = str(compute_stream_uri(sid, name))
            if ref != expected:
                raise ValueError(
                    f"Managed reference URI mismatch for point {property_uri}: "
                    f"graph has {ref}, expected {expected} from "
                    f"source_id={sid!r}, stream_name={name!r}"
                )
            try:
                kind = normalize_value_kind(value_kind)
            except ValueError as error:
                raise ValueError(f"stream {ref}: {error}") from error
            stream_refs[ref] = {"source_id": sid, "stream_name": name, "value_kind": kind}
            if property_uri is not None:
                point_refs.setdefault(str(property_uri), set()).add(ref)
            stream_units.setdefault(ref, set()).add((property_unit, stream_unit))
        self._stream_refs, self._point_refs = stream_refs, point_refs
        self._stream_units = stream_units
        self._refs_revision = revision
        return len(stream_refs)

    def _catalog_candidate(self, plan) -> tuple[str, bytes]:
        """Capture raw registrations and the candidate plan's derived points as
        ``(sha256_revision, canonical_json_bytes)`` for Escapement to store."""
        from acquirium.replacements import resolve, units

        self._current_refs()
        kinds = {
            ref: attrs["value_kind"] for ref, attrs in self._stream_refs.items()
            if not attrs["source_id"].startswith(DERIVED_SOURCE_PREFIX)
        }
        point_refs = {
            point: sorted(refs & kinds.keys()) for point, refs in self._point_refs.items()
            if refs & kinds.keys()
        }
        raw_units = {ref: sorted(self._stream_units.get(ref, ()), key=str) for ref in kinds}
        for template in plan["templates"]:
            for record in template["annotations"]["outputs"]:
                ref = record["stream"]
                point_refs.setdefault(output_point(ref), []).append(ref)
                kinds[ref] = record["value_kind"]
                raw_units[ref] = [[record["unit"], None]] if record["unit"] else []
        raw = resolve(plan, kinds, view="raw")
        # A replacement inherits its source's kind at the same inference cut.
        # The ordinary transform refresh can project that change back into RDF later.
        for ref, source in raw.items():
            if ref != source and source in kinds:
                kinds[ref] = kinds[source]
        payload = canonical_json({
            "points": point_refs, "kinds": kinds, "raw_units": raw_units,
            "canonical": resolve(plan, kinds, view="canonical"), "raw": raw,
            "units": units(plan),
        }).encode()
        return sha256(payload).hexdigest(), payload

    def _catalog_at(self, snapshot) -> dict:
        """Decode the stream catalog published at ``snapshot``, cached by digest."""
        revision = snapshot.catalog_revision
        if revision is None:
            return _EMPTY_CATALOG
        cached = self._catalog_cache.get(revision)
        if cached is not None:
            return cached
        payload = snapshot.catalog()
        if payload is None:
            raise RuntimeError(f"stream catalog {revision} is missing")
        catalog = json.loads(payload)
        if len(self._catalog_cache) >= 8:
            self._catalog_cache.pop(next(iter(self._catalog_cache)))
        self._catalog_cache[revision] = catalog
        return catalog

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

    def graph_status(self, *, fresh: bool = False) -> dict[str, int | bool]:
        """Return source and derived-query generation status.

        Queued experiment writes are published first, so the version covers
        every committed write. Clients cache attribute discovery by version;
        a version that missed queued runs would keep their new keys unknown.
        With ``fresh``, wait until the query view reflects every write made
        before the call, so queries sent afterwards see at least
        ``published_version``.
        """
        self.experiments.publish_queued_metadata()
        if fresh:
            with self.graph_store.current_query_view():
                pass
        return self.graph_store.graph_status()

    @semantic_update
    def insert_graph(
        self,
        rdf_graph: str,
        format: str = "turtle",
        replace: bool = True,
        *,
        source_id: str,
    ) -> dict[str, str]:
        """
        Insert RDF graph into one explicitly owned deployment data graph.

        The embedding indexes cover the bundled ontologies only, so an insert
        does not rebuild them.

        The RDF commits before transform reconciliation. Return any reconciliation
        error separately so callers can repair the graph against the published plan.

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
                with self._editing_source(source_id):
                    graph_uri = self.graph_store.source_graph_uri(source_id)
                    self.graph_store.insert_graph(
                        rdf_graph,
                        format=format,
                        replace=replace,
                        graph_uri=graph_uri,
                        check=lambda incoming: self._refuse_held_streams(incoming.all_nodes()),
                    )
            logging.info("acquirium: inserted graph into store")
            # Embedding corpus is the static ontoenv vocabularies, not
            # inserted data — no per-insert reindex. Syncing here reports a
            # bad stream registration to the caller that made it.
            with timed_debug(logger, "insert_graph: _sync_stream_refs_from_graph"):
                self._sync_stream_refs_from_graph()
        except Exception as e:
            logging.error("acquirium: failed to insert graph: %s", e)
            raise
        return {}

    def _editing_source(self, source_id: str):
        """Hold the experiment metadata edit while writing a source graph it
        owns; any other source needs nothing."""
        owned = source_id in {METADATA_SOURCE_ID, "experiments"} or source_id.startswith(EXPERIMENT_SOURCE_PREFIX)
        return self.experiments.metadata.edit() if owned else nullcontext()

    # Transform changes write derived stream metadata to the graph, which the
    # next _current_refs() call picks up.
    def recover_transforms(self) -> None:
        self.transforms.recover()
        try:
            self.experiments.recover_recordings()
        except Exception:
            logger.exception("experiment recording recovery will be retried on the next recording")

    def _refresh_experiment_transforms(self) -> None:
        with self.transforms.lock:
            # Delivery without installed transforms must not submit an empty plan:
            # it would consume capacity reserved for experiment samples.
            if not self.transforms.state["transforms"]:
                return
        self.transforms.refresh()

    def apply_transforms(self, transforms, *, dry_run=False, background=False, locations=None, staged=None):
        """Install exactly ``transforms``, the configured set; see ``Transforms.apply``."""
        result = self.transforms.apply(transforms, dry_run=dry_run, background=background, locations=locations, staged=staged)
        if dry_run:
            return result
        # Installing projects new output metadata. Publish the matching query
        # view before a client can query those outputs using the result.
        self._current_refs()
        return result

    def _current_refs(self) -> None:
        """Resync the reference maps if the graph changed since the last sync.

        No transforms lock: an install can hold it for seconds, and ingest and reads
        must not wait on that. The maps are replaced whole, never mutated, so
        a reader sees either the old or the new registrations.
        """
        revision = self.graph_store.graph_status()["source_version"]
        if self._refs_revision < revision:
            with self._refs_lock:
                # Source versions only grow. A sync that finished while this
                # caller waited already covers the revision it observed.
                if self._refs_revision < revision:
                    self._sync_stream_refs_from_graph()

    def resolve_storage_keys(self, uris, *, view="canonical", epoch=None):
        """Resolve points and stream references against one published catalog."""
        snapshot = self.core.engine.snapshot(epoch)
        return self._resolve_at(uris, view, self._catalog_at(snapshot), snapshot=snapshot)

    @classmethod
    def _resolve_at(cls, uris, view, catalog, *, snapshot=None):
        """Resolve each point and replacement chain to one stream."""
        streams = cls._streams_at(uris, view, catalog, snapshot=snapshot)
        for uri, found in streams.items():
            if len(found) != 1:
                raise ValueError(f"point {uri!r} has multiple references; select an explicit stream_uri")
        return {uri: found[0] for uri, found in streams.items()}

    @staticmethod
    def _streams_at(uris, view, catalog, *, snapshot=None, streams=None):
        """Resolve each point and replacement chain using the caller's catalog.

        A point has several streams when its readings changed name, as a column
        of a log file can from one version to the next. ``streams`` states the
        streams of some ``uris`` in place of the catalog.
        """
        from acquirium.replacements import STORAGE_VIEWS, ready_canonical

        if view not in STORAGE_VIEWS:
            raise ValueError("view must be 'canonical' or 'raw'")
        if unknown := (streams or {}).keys() - set(uris):
            raise ValueError(f"streams must only name requested uris, not {', '.join(sorted(unknown))}")
        points = catalog["points"] | (streams or {})
        replacements = {} if view == "stored" else catalog[view]
        refs_by_uri = {uri: points.get(uri, (uri,)) for uri in uris}
        stages = {ref: replacements.get(ref, ref) for refs in refs_by_uri.values() for ref in refs}
        if view == "canonical" and snapshot is not None:
            stages = ready_canonical(snapshot, stages)
        return {uri: tuple(dict.fromkeys(stages[ref] for ref in refs)) for uri, refs in refs_by_uri.items()}

    def timeseries_batch(self, uri, start=None, end=None, limit=None, order="asc",
                         batch_size=10_000, value_mode="default", epoch=None, after=None,
                         view="canonical"):
        """Read one view at one epoch; ``after`` waits for live evaluation."""
        return self._pinned_read([uri], view, value_mode, epoch, after, single=True,
                                 start=start, end=end, limit=limit, order=order, batch_size=batch_size)

    def timeseries_batches_many(self, uris, start=None, end=None, limit=None, order="asc",
                                batch_size=10_000, value_mode="default", epoch=None, after=None,
                                view="canonical", streams=None):
        """Read several URIs' views at one epoch as ``LABELLED_SCHEMA`` batches.

        Each row's ``uri`` is the URI that asked for it. ``limit`` and
        ``order`` apply per URI, and a ``default`` mode reads each stream in
        its own kind, so every URI gets the rows ``timeseries_batch`` would
        give it at the same epoch. ``streams`` can state the streams of a URI.
        """
        uris = list(dict.fromkeys(uris))
        if not uris:
            raise ValueError("uris must name at least one stream")
        return self._pinned_read(uris, view, value_mode, epoch, after, single=False, streams=streams,
                                 start=start, end=end, limit=limit, order=order, batch_size=batch_size)

    def timeseries_reduced(self, how, start=None, end=None, limit=None, order="asc",
                           batch_size=10_000, value_mode="default", epoch=None, after=None,
                           view="canonical", streams=None):
        """Reduce the readings of several URIs at one epoch, as ``LABELLED_SCHEMA`` batches.

        ``how`` maps each URI to its ``Resample``, ``Align`` or ``Changes``, and the
        rows come in the order of its URIs. ``limit`` and ``order`` apply to the
        reduced rows of each URI, never to the readings behind them. ``streams`` can
        state the streams of a URI. Everything is computed before this returns, so
        its errors reach HTTP before it sends headers.
        """
        if limit is not None and limit < 0:
            raise ValueError("limit must be nonnegative")
        mode = normalize_value_mode(value_mode)
        if mode == "coalesce" or (mode == "typed" and not all(isinstance(plan, Changes) for plan in how.values())):
            raise ValueError(f"value_mode={mode!r} mixes numbers and text: reduce one with 'numeric' or 'text'. "
                             "Only changes can be found in both, with 'typed'")
        snapshot = self._read_snapshot(epoch, after)
        reads = self._resolve_reads(how, view, mode, snapshot, streams)
        for uri, (_, kind) in reads.items():
            if kind == "text":
                try:
                    how[uri].check_text()
                except ValueError as error:
                    raise ValueError(f"{uri} is read as text: {error}") from None
        frames = reduce_streams(self.core.stream_pages(reads, start=start, end=end, snapshot=snapshot), how)
        if order == "desc":
            frames = {uri: frame.reverse() for uri, frame in frames.items()}
        return frame_batches({uri: frame[:limit] for uri, frame in frames.items()}, batch_size)

    def _read_snapshot(self, epoch, after):
        """Wait for live evaluation, then enforce the requested historical cut."""
        if after is not None:
            # The receipt sets a lower bound. Its evaluation snapshot may
            # predate a correction already visible to an unpinned reader.
            self.core.wait_for(after)
            if epoch is not None and epoch < self.core.epochs_of([after])[0]:
                raise ValueError("epoch precedes the after receipt")
        return self.core.engine.snapshot(epoch)

    def _resolve_reads(self, uris, view, mode, snapshot, streams=None):
        """The ``(stream, kind)`` that each URI reads at ``snapshot``. In ``default``
        mode that is the kind of the stream itself. A point with several streams
        reads a tuple of them, as one history."""
        catalog = self._catalog_at(snapshot)
        reads = {}
        for uri, own in self._streams_at(uris, view, catalog, snapshot=snapshot, streams=streams).items():
            if len(own) > 1:
                own = self._one_history(uri, own, mode, catalog, snapshot)
            kind = normalize_value_kind(catalog["kinds"].get(own[0], "numeric")) if mode == "default" else mode
            reads[uri] = (own if len(own) > 1 else own[0], kind)
        return reads

    @staticmethod
    def _one_history(point, streams, mode, catalog, snapshot):
        """The streams of a point, the one that was read last first. Where two
        have a reading at the same time that one counts: it has the name in use now.

        Raise when their values cannot stand in one column.
        """
        kinds, units = set(), set()
        for stream in streams:
            kinds.add(normalize_value_kind(catalog["kinds"].get(stream, "numeric")))
            # A stream without a unit of its own has the unit of its point.
            units.update(own or shared for shared, own in catalog["raw_units"].get(stream, ()) if own or shared)
        if mode == "default" and len(kinds) > 1:
            raise ValueError(f"point {point!r} has streams of numbers and of text; "
                             "select a value_mode or an explicit stream_uri")
        if len(units) > 1:
            raise ValueError(f"point {point!r} has streams in different units ({', '.join(sorted(units))}); "
                             "select an explicit stream_uri")
        last = {row["stream"]: row["last"] for row in snapshot.extent(list(streams))}
        # Streams without readings come last, and the name settles a draw.
        return tuple(sorted(streams, key=lambda stream: (stream in last, last.get(stream), stream), reverse=True))

    def _pinned_read(self, uris, view, value_mode, epoch, after, *, single, streams=None, **bounds):
        """Resolve all requested labels and value kinds at the snapshot we read.

        ``after`` first waits for live evaluation. Resolution and
        validation run before this returns, so their errors reach HTTP
        before it sends headers; the snapshot lease then belongs to the
        generator until it is exhausted or closed.
        """
        mode = normalize_value_mode(value_mode)

        def pinned_batches():
            snapshot = self._read_snapshot(epoch, after)
            reads = self._resolve_reads(uris, view, mode, snapshot, streams)
            if single and mode != "typed":
                stream, kind = reads[uris[0]]
                batches = self.core.batches(stream, mode=kind, snapshot=snapshot, **bounds)
            else:
                batches = self.core.labelled_batches(reads, snapshot=snapshot, **bounds)
            yield
            yield from batches

        batches = pinned_batches()
        next(batches)
        return batches

    def stream_views(self, uris, *, epoch=None):
        """Pin an epoch and resolve each stream's views at that snapshot."""
        if epoch is None:
            snapshot, _ = self.engine_snapshot()
        else:
            snapshot = self.core.engine.snapshot(epoch)
        return self._catalog_stream_views(uris, snapshot, self._catalog_at(snapshot))

    @staticmethod
    def _catalog_stream_views(uris, snapshot, catalog):
        """Look up replacement targets and raw units together."""
        from acquirium.replacements import ready_canonical

        heads = ready_canonical(snapshot, {uri: catalog["canonical"].get(uri, uri) for uri in uris})
        streams, raw_units = {}, {}
        for uri in uris:
            head = heads[uri]
            raw = catalog["raw"].get(uri, uri)
            streams[uri] = {"canonical": head, "raw": raw, "unit": catalog["units"].get(head)}
            raw_units[raw] = catalog["raw_units"].get(raw, [])
        return {"epoch": snapshot.epoch, "streams": streams, "raw_units": raw_units}

    def sparql_snapshot(self, query, include_dependencies, stream_columns):
        """Resolve a semantic query and capture its stream views at one epoch."""
        self.experiments.publish_queued_metadata()
        if not self.transforms.catch_up():
            return {"plan_current": False}
        with self.transforms.lock, self.graph_store.current_query_view() as revision:
            snapshot = self.core.engine.snapshot()
            if not self.transforms.reflects_revision(revision):
                return {"plan_current": False}
            catalog = self._catalog_at(snapshot)
            result = self.graph_store.sparql_query(
                query, include_dependencies=include_dependencies, wait_for_fresh=True,
            )
            columns = [i for i, name in enumerate(result["columns"]) if name in stream_columns]
            refs = {str(row[i]) for row in result["rows"] for i in columns if row[i] is not None}
            return {"query": result, "views": self._catalog_stream_views(refs, snapshot, catalog)}

    def engine_snapshot(self, *, timeout: float = 30.0):
        """The latest snapshot, once its plan reflects the metadata graph as
        of this call, and whether it does.

        Readers that resolve streams in the graph and then pin an epoch take
        it here. They wait only while a graph write is ahead of the published
        plan, and at most ``timeout`` seconds for an install under way."""
        current = self.transforms.catch_up(timeout)
        if not current:
            logger.warning(
                "engine snapshot: the published plan does not reflect the latest "
                "metadata yet; reads at it may miss or include transform outputs"
            )
        return self.core.engine.snapshot(), current

    def timeseries_info_batch(self, uris, *, view="canonical", epoch=None, after=None):
        """Resolve and count streams at the requested epoch or the latest snapshot.

        For a point with several streams, a time that two of them share counts twice.
        """
        snapshot = self._read_snapshot(epoch, after)
        streams = self._streams_at(uris, view, self._catalog_at(snapshot), snapshot=snapshot)
        info = self.core.info({stream for own in streams.values() for stream in own}, snapshot=snapshot)

        def together(own):
            """The counts and bounds of all the streams of one URI."""
            found = [info[stream] for stream in own if info[stream]["row_count"]]
            return dict(
                row_count=sum(each["row_count"] for each in found),
                earliest=min((each["earliest"] for each in found), default=None),
                latest=max((each["latest"] for each in found), default=None),
            )

        return {uri: together(own) for uri, own in streams.items()}

    def timeseries_exists_batch(self, uris: list[str], *, view="canonical", epoch=None) -> list[str]:
        """The stream or point URIs among ``uris`` that have any row."""
        info = self.timeseries_info_batch(uris, view=view, epoch=epoch)
        return sorted(uri for uri, stats in info.items() if stats["row_count"])

    def insert_timeseries_batch(self, source_id, streams, *, request_id=None, replace=()) -> IngestResult:
        """Upsert ``{stream_name: rows}`` in one request; each stream named in
        ``replace`` holds exactly its supplied rows afterwards."""
        import polars as pl
        from acquirium.internals.timestamps import times_ns
        refs, times, values = [], [], []
        for name, rows in streams.items():
            ref = str(compute_stream_uri(source_id, name))
            for timestamp, value in rows:
                refs.append(ref)
                times.append(timestamp)
                values.append(value)
        times = times_ns(times)
        frame = pl.DataFrame({"stream_uri": pl.Series(refs, dtype=pl.String),
                              "ts": pl.Series(times, dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
                              "value": typed_value_series(values)})
        replaced = {str(compute_stream_uri(source_id, name)) for name in replace}
        return self._ingest(source_id, frame, request_id, replace=replaced)

    def insert_timeseries_frame(self, source_id, frame, *, request_id=None) -> IngestResult:
        """Resolve Arrow stream names to references and preserve the value column's dtype."""
        import polars as pl

        with insert_phases.phase("name streams"):
            names = frame["stream_name"].unique().to_list()
            if any(not isinstance(name, str) or not name for name in names):
                raise ValueError("stream_name must be a nonempty string")
            refs = {name: str(compute_stream_uri(source_id, name)) for name in names}
            if not {"ts", "value"}.issubset(frame.columns):
                raise ValueError("Arrow ingest requires ts and value columns")
            frame = frame.select(pl.col("stream_name").replace_strict(refs).alias("stream_uri"), "ts", "value")
        return self._ingest(source_id, frame, request_id)

    def _ingest(self, source_id, frame, request_id, *, replace=()) -> IngestResult:
        """Submit ``stream_uri``/``ts``/``value`` rows, each value stored as its
        stream's declared kind."""
        import polars as pl
        refs = set(frame["stream_uri"].unique().to_list()) | set(replace)
        # Hold admission through validation and submission so deletion drains both.
        with self.lifecycle.admitting(refs):
            with insert_phases.phase("check streams"):
                kinds = self._validate_refs(source_id, refs)
                # Attach the registered kinds so the engine adapter can normalize readings.
                frame = frame.with_columns(
                    pl.col("stream_uri").replace_strict(kinds, return_dtype=pl.String).alias("value_kind")
                )
            return self.core.ingest(source_id, request_id or str(uuid.uuid4()), frame, replace=replace)

    def _validate_refs(self, source, references):
        """Each registered reference's value kind; unregistered or foreign
        references fail.

        Every write that registers a stream resyncs the maps before it
        returns, so a known reference is current. Only an unknown one, such
        as an experiment stream published through the metadata outbox, needs
        a resync before it fails.
        """
        if any(reference not in self._stream_refs for reference in references):
            self._current_refs()
        kinds = {}
        for reference in references:
            declaration = self._stream_refs.get(reference)
            if declaration is None:
                raise UnregisteredStream(f"stream {reference!r} is not registered")
            if declaration["source_id"] != source:
                raise ValueError("stream source mismatch")
            kinds[reference] = declaration["value_kind"]
        return kinds

    def delete_timeseries(self, source_id, stream_name, timestamps, *, request_id=None) -> IngestResult:
        import polars as pl
        from acquirium.internals.timestamps import time_ns
        reference = str(compute_stream_uri(source_id, stream_name))
        with self.lifecycle.admitting({reference}):
            self._validate_refs(source_id, {reference})
            frame = pl.DataFrame({"stream_uri": [reference] * len(timestamps),
                                  "ts": pl.Series([time_ns(value) for value in timestamps], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
                                  "value": pl.Series([None] * len(timestamps), dtype=pl.Float64),
                                  "operation": ["delete"] * len(timestamps)})
            return self.core.ingest(source_id, request_id or str(uuid.uuid4()), frame)

    def insert_log(self, entry: LogEntry) -> None:
        property_uri = URIRef(entry.property_uri)
        log_uri = URIRef(f"{property_uri}_log")
        graph = Graph()
        graph.add((property_uri, HAS_LOG, log_uri))
        graph.add((log_uri, RDF.type, LOGBOOK))
        with self._logbook_lock:
            self.logbook.insert(entry)
            self.graph_store.insert_graph(graph, graph_uri=self.graph_store.acquirium_graph_uri)

    def query_logs(self, property_uri: str, log_time_interval: TimeIntervalModel | None = None,
                   obs_time_interval: TimeIntervalModel | None = None) -> list[LogEntry]:
        return self.logbook.query(property_uri, log_time_interval, obs_time_interval)

    def delete_logs(self, property_uri: str) -> bool:
        uri = URIRef(property_uri).n3()
        with self._logbook_lock:
            self.logbook.delete(property_uri)
            self.graph_store.sparql_update(
                f"DELETE WHERE {{ {uri} <{HAS_LOG}> ?log . ?log a <{LOGBOOK}> . }}",
                graph_uri=self.graph_store.acquirium_graph_uri,
            )
        return True

    @semantic_update
    def sparql_update(self, update: str, source_id: str) -> dict[str, Any]:
        """Execute a SPARQL UPDATE against one explicitly owned data graph.

        It lets a component remove exactly the triples it registered without
        granting updates to ontology graphs.
        """
        with self._editing_source(source_id):
            self._refuse_held_streams(update_inserted_terms(update))
            graph_uri = self.graph_store.source_graph_uri(source_id)
            result = self.graph_store.sparql_update(update, graph_uri=graph_uri)
        self._sync_stream_refs_from_graph()
        return result

    def _refuse_held_streams(self, terms) -> None:
        """Refuse a raw graph write that names a stream a deletion holds.

        A registration must wait for retirement to finish.
        """
        refs = set()
        for term in terms:
            if isinstance(term, URIRef):
                value = str(term)
                refs.add(value.removesuffix("__point"))
        self.lifecycle.check_registration(refs)

    @semantic_update
    def register_streams(self, streams) -> dict[str, Any]:
        """Register streams: the one place a stream reference enters the graph.

        ``Registrar`` reads the graph and plans every write before any is
        applied, so a conflict raises ``ValueError`` and changes nothing.
        The writes then run in order under the transforms lock, which keeps a
        concurrent registration or install from planning against a graph
        half written by this one. One resync makes the new references
        visible to ingest before this returns, and one reconcile recompiles
        the transforms that read them. Reports warnings, whether anything
        changed, retained unit corrections and any reconciliation error.
        """
        return self._register_streams(streams)

    def _check_registration(self, streams):
        """Check the whole batch while the semantic lock excludes deletion."""
        streams = list(streams)
        self.lifecycle.check_registration(
            str(compute_stream_uri(stream["source_id"], stream["stream_name"])) for stream in streams
            if isinstance(stream.get("source_id"), str) and stream.get("stream_name") is not None
        )
        return streams

    def preview_actor_outputs(self, streams):
        """Replay the same ordered registration edits on private graph copies."""
        from acquirium.registration import Registrar

        with self.transforms.lock:
            revision = self.graph_store.graph_status()["source_version"]
            streams = self._check_registration(streams)
            writes, _ = Registrar(self, published_only=True).plan(streams)
            staged = {}
            for source, change in writes:
                if source not in staged:
                    staged[source] = self.graph_store.data_graph(source)
                if isinstance(change, Graph):
                    staged[source] += change
                else:
                    staged[source].update(change)
            return revision, staged

    def register_actor_outputs(self, streams):
        """Register under the edit lock. The following install reconciles the new declarations."""
        with self.transforms.lock:
            return self._register_streams(streams, actor_outputs=True)

    def _register_streams(self, streams, *, actor_outputs=False):
        """Plan the full set under the caller's lock before making any graph edits."""
        from acquirium.registration import Registrar

        streams = self._check_registration(streams)
        registrar = Registrar(self, published_only=actor_outputs)
        writes, warnings = registrar.plan(streams)
        for source_id, change in writes:
            with self._editing_source(source_id):
                graph_uri = self.graph_store.source_graph_uri(source_id)
                if isinstance(change, Graph):
                    self.graph_store.insert_graph(change, graph_uri=graph_uri)
                else:
                    self.graph_store.sparql_update(change, graph_uri=graph_uri)
        if writes:
            self._sync_stream_refs_from_graph()
        return {"warnings": warnings, "changed": bool(writes), "unit_conflicts": registrar.unit_conflicts}

    @semantic_update
    def correct_unit(self, node: str, unit: str | None, *, relabel: bool = False) -> dict[str, Any]:
        """Correct the unit of a stream or of a property and its streams;
        see ``acquirium.Server.units``. Runs under the transforms lock, and
        the recompile after it recalculates transforms whose input
        conversion changed."""
        from acquirium.Server import units

        result = units.correct(self, node, unit, relabel=relabel)
        if result["changed"]:
            logger.info("unit of <%s> corrected from %s to %s for %d stream(s), %d with stored readings",
                        result["target"], result["before"] or "no unit", result["after"] or "no unit",
                        len(result["streams"]), result["recorded"])
        return result

    # ----- stream deletion (see acquirium.Server.deletion) -----

    def preview_stream_deletion(self, **name) -> dict[str, Any]:
        """What deleting one stream would do, changing nothing. Name it as
        ``Deletions.resolve`` accepts."""
        source_id, stream_name, _ = self.deletions.resolve(**name)
        return self.deletions.preview(source_id=source_id, stream_name=stream_name)

    def delete_stream(self, *, request_id=None, expect=None, **name) -> dict[str, Any]:
        """Delete one source stream and return its deletion record."""
        source_id, stream_name, _ = self.deletions.resolve(request_id=request_id, **name)
        from acquirium.Server.deployment import reload_lock

        # Registration and child setup span several semantic transactions.
        # An actor output can only be retired between complete reloads.
        with reload_lock if source_id.startswith("actor:") else nullcontext():
            record = self.deletions.delete(source_id=source_id, stream_name=stream_name,
                                           request_id=request_id, expect=expect)
        return record.to_dict()

    def deleted_streams(self, *, source_id=None) -> list[dict[str, Any]]:
        """Deletion requests, including failures and completed retirements."""
        return self.deletions.listing(source_id=source_id)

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
        compatible = converter.check_compatible(src, tgt)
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
        example a worker pool killed after its runtime is gone) cannot skip
        the stores that still need closing.
        """
        logger.debug("Manager.close: shutting down")
        steps = [
            ("experiment ledger", self.ledger.close),
            ("Escapement", self._close_engine),
            ("graph store", self.graph_store.close),
        ]
        for label, close in steps:
            try:
                close()
            except Exception:
                logger.exception("Manager.close: failed to close %s", label)
        # An Escapement snapshot stays readable after the engine closes, and
        # keeps the store's file ownership until it is freed. A snapshot can
        # be reachable only from cyclic garbage, such as the frame of a
        # finished request that an exception's traceback still references
        # (rdflib's SPARQL update leaves one). Collect it now, so this process
        # can open the same data directory again.
        gc.collect()
        logger.debug("Manager.close: done")

    def _close_engine(self) -> None:
        if not self.core.close(timeout=self.drain_timeout):
            # The engine is still stopping, and its status stays readable.
            logger.warning(
                "Manager.close: Escapement did not drain within %ss; leaving %d "
                "pending request(s) for the next start",
                self.drain_timeout, self.core.engine.status()["pending"],
            )

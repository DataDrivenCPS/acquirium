"""Store asserted RDF by owner and publish inferred RDF for queries.

Source writes advance the generation. A background worker builds a query
view from one source and ontology snapshot, then publishes it if both
generations are still current. Transform selection can infer a temporary view
with proposed transform output graphs before publishing those graphs to the
source dataset.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable, Iterable
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from threading import Condition, Lock, RLock, Thread
from typing import Any
from urllib.parse import unquote

from ontoenv import OntoEnv
import pyoxigraph as ox
import shifty
from pyoxigraph import NamedNode, RdfFormat
from rdflib import Dataset, Graph, Literal, RDF, URIRef
from rdflib.graph import DATASET_DEFAULT_GRAPH_ID
from rdflib.namespace import XSD, OWL, NamespaceManager
from oxrdflib.store import from_ox


## ALL NAMESPACES AND INTERNAL PREDICATES HERE ##
from acquirium.internals.internals_namespaces import *

from acquirium.internals._log import timed_debug
from acquirium.internals.atomic_file import write_atomic
from acquirium._ontologies import (
    BUNDLED_FILES,
    load_bundled_graph,
    rename_ontology_iri,
)
from acquirium.Server.config import OntologySource
from acquirium.Storage.graph_registry import (
    ACQUIRIUM_GRAPH_URI, DERIVED_SOURCE_PREFIX, METADATA_SOURCE_ID, PLANT_SOURCE_ID, SOURCE_GRAPH_PREFIX,
)
from acquirium.Storage.graph_registry import source_graph_uri as _compute_source_graph_uri

_logger = logging.getLogger("acquirium.graph_store")

# rdflib's name for a namespace nothing declared. Which number a namespace
# gets depends only on the order URIs happened to be serialized in, so these
# are never bound: they would make the same URI read differently from one
# client, or one restart, to the next.
_GENERATED_PREFIX = re.compile(r"^ns\d+$")


def _literal_dt(value: datetime) -> Literal:
    '''
    Convert a datetime to an XSD.dateTime Literal in UTC.
    '''
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return Literal(value.isoformat(), datatype=XSD.dateTime)


def _maybe_literal_dt(value: Literal | None) -> datetime | None:
    '''
    convert an XSD.dateTime Literal to a datetime object in UTC.
    Return None if value is None or cannot be parsed.
    '''
    if value is None:
        return None
    try:
        return datetime.fromisoformat(str(value))
    except ValueError:
        return None


def _external_uri(subject: URIRef) -> str:
    '''
    Convert an internal URIRef to an external string representation.
    If the URIRef is from a point, strip the prefix.
    '''
    uri_str = str(subject)
    if uri_str.startswith(ACQUIRIUM_POINT_NS):
        return uri_str[len(ACQUIRIUM_POINT_NS) :]
    return uri_str


def _graph_affects_closure(graph: Graph) -> bool:
    """Return True if *graph* can change owl:imports-driven closure."""
    return any(graph.triples((None, OWL.imports, None))) or any(
        graph.triples((None, RDF.type, OWL.Ontology))
    )


def _closure_triples(graph: Graph) -> frozenset:
    """The triples of *graph* that drive the import closure."""
    return frozenset(graph.triples((None, OWL.imports, None))) | frozenset(
        graph.triples((None, RDF.type, OWL.Ontology))
    )


# The update operations that can take triples out of a graph. A keyword that
# only appears inside a literal costs a needless prune, never a missed one.
def update_inserted_terms(update: str) -> set:
    """The terms an update's ``INSERT DATA`` and ``INSERT`` templates name
    outright, in any graph. A template variable can stand for anything its
    ``WHERE`` finds, and ``LOAD`` for anything it reads; neither shows here."""
    from rdflib.plugins.sparql import prepareUpdate

    terms = set()
    for request in prepareUpdate(update).algebra:
        clause = request if request.name == "InsertData" else request.get("insert") if request.name == "Modify" else None
        if not hasattr(clause, "get"):
            # No insert at all: rdflib leaves a DELETE ... WHERE's insert
            # empty, not a clause.
            continue
        triples = list(clause.get("triples") or ())
        for graph_triples in (clause.get("quads") or {}).values():
            triples += graph_triples
        terms.update(term for triple in triples for term in triple)
    return terms


_REMOVING_UPDATE = re.compile(r"\b(DELETE|CLEAR|DROP|MOVE|COPY)\b", re.IGNORECASE)


def prune_orphan_metadata(dataset: Dataset, metadata_graph_uri: URIRef) -> None:
    """Drop metadata about nodes no other graph mentions any more.

    A metadata triple stays while its subject appears (as subject or
    object) in some graph other than the metadata graph. Only the subject
    is checked: a URI value is a value, and may point anywhere, inside the
    graph or not. Run after a write that removed triples from a source
    graph, so metadata never outlives the node it describes.
    """
    m = f"<{metadata_graph_uri}>"
    update = (
        f"DELETE {{ GRAPH {m} {{ ?s ?p ?o }} }}\n"
        f"WHERE {{\n  GRAPH {m} {{ ?s ?p ?o }}\n"
        f"  FILTER NOT EXISTS {{ GRAPH ?g {{ {{ ?s ?a ?b }} UNION {{ ?c ?d ?s }} }} FILTER(?g != {m}) }}\n"
        f"}}"
    )
    # This runs after every source write. rdflib evaluates the NOT EXISTS for
    # each metadata triple against every graph (seconds on a modest plant);
    # Oxigraph's engine runs the same update in milliseconds.
    native = getattr(dataset.store, "_inner", None)
    (native.update if isinstance(native, ox.Store) else dataset.update)(update)


# Kept at the old cache IRI so a warm start overwrites the former materialized
# ``inferred + dependencies`` cache instead of leaving it in the query dataset.
_DEPENDENCY_QUERY_GRAPH = URIRef(str(ACQUIRIUM_NS.ImportsUnionGraph))
_INFERRED_DATA_GRAPH = URIRef(str(ACQUIRIUM_NS.InferredDataGraph))
# A query's default graph: inferred deployment data, then the ontology closure.
_QUERY_DEFAULT_GRAPHS = (
    NamedNode(str(_INFERRED_DATA_GRAPH)), NamedNode(str(_DEPENDENCY_QUERY_GRAPH)),
)
# Deployment data inferred with a transform compilation's staged output graphs.
_SELECTION_GRAPH = URIRef(str(ACQUIRIUM_NS.SelectionDataGraph))
_SELECTION_DEFAULT_GRAPHS = (NamedNode(str(_SELECTION_GRAPH)), NamedNode(str(_DEPENDENCY_QUERY_GRAPH)))


def _replace_named_graph(dataset: Dataset, graph: Graph, graph_uri: URIRef) -> None:
    """Clear ``graph_uri`` in *dataset* and reload it from *graph*.

    Serializes once to N-Triples (rdflib's fastest writer) and loads through
    pyoxigraph in a single call — far cheaper than rdflib's per-triple,
    per-FFI-crossing ``ctx.add()`` on the ~500k-triple bundled ontologies.

    Uses ``Store.load``, never ``Store.bulk_load``: the bulk loader parses
    N-Triples in parallel batches without a consistent blank-node label -> id
    mapping across them, so a blank node referenced in one batch and described
    in another is split into two nodes. That silently shreds every multi-triple
    blank-node structure in the SHACL-heavy ontologies (s223's ``sh:sparql`` /
    ``sh:rule`` / ``sh:path``), which shifty >=0.4 then rejects as an invalid
    shapes graph. ``load`` keeps one mapping and is faster here anyway.
    """
    dataset.graph(graph_uri).remove((None, None, None))
    if not len(graph):
        return
    nt = graph.serialize(format="nt", encoding="utf-8")
    dataset.store._inner.load(
        input=nt, format=RdfFormat.N_TRIPLES, to_graph=NamedNode(str(graph_uri)),
    )


def _query_result(result):
    """Convert native ASK, SELECT, and graph answers to the client row shape."""
    if isinstance(result, ox.QueryBoolean):
        return {"columns": [], "rows": [[bool(result)]]}
    if isinstance(result, ox.QuerySolutions):
        return {
            "columns": [str(v.value) for v in result.variables],
            "rows": [[from_ox(cell) for cell in row] for row in result],
        }
    if isinstance(result, ox.QueryTriples):
        triples = Graph()
        triples += (from_ox(t) for t in result)
        return {"columns": ["triple"], "rows": [[triple] for triple in triples]}
    raise ValueError(f"Unexpected query result: {result!r}")


def _cell_datatype(cell: dict[str, Any] | None) -> str | None:
    """``"iri"`` for a node, the XSD IRI of a typed literal, else ``None``."""
    if not cell:
        return None
    if cell.get("type") == "uri":
        return "iri"
    return cell.get("datatype")


def sparql_results_to_rows(serialized: bytes) -> dict[str, Any]:
    """Decode SPARQL results into rows of text and their RDF datatypes."""
    payload = json.loads(serialized)
    if "boolean" in payload:
        return {"columns": [], "rows": [[bool(payload["boolean"])]]}
    columns = payload["head"].get("vars", [])
    bindings = payload["results"].get("bindings", [])
    rows = [[binding.get(column, {}).get("value") for column in columns] for binding in bindings]
    datatypes = [[_cell_datatype(binding.get(column)) for column in columns] for binding in bindings]
    return {"columns": columns, "rows": rows, "datatypes": datatypes}


class _SelectionSnapshot:
    """Resolve transform inputs against the proposed set of output owners.

    Metadata queries retain installed outputs except obsolete sources.
    Input queries substitute the candidates compiled so far. The selection
    lock protects the temporary query graph until the context exits.
    """

    def __init__(self, store, revision, desired, published, staged):
        self._staged = staged or {}
        self._store, self.revision = store, revision
        self._owners = desired | published
        self._obsolete = published - desired
        self._has_published_apps = bool(published)
        self._inferred = False
        self._query_sources = None
        self._selection_built = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        try:
            if self._selection_built:
                self._store._drop_selection()
        finally:
            self._store._selection_lock.release()

    def sparql_query(self, query, *, wait_for_fresh=False):
        """Query the freshest published view or infer a view for staged data."""
        if not self._obsolete and not self._staged:
            return self._store.sparql_query(query, wait_for_fresh=True)
        if not self._inferred:
            self._selection_built = True
            self._store._publish_selection(self._staged | {name: Graph() for name in self._obsolete})
            self._inferred, self._query_sources = True, None
        return self._store._query_selection(query)

    def query_with_sources(self, query, sources):
        """Query the base graph inferred with only the caller's candidate transform sources."""
        if not sources and not self._has_published_apps and not self._staged:
            return self._store.sparql_query(query, wait_for_fresh=True)
        if self._query_sources != sources:
            self._selection_built = True
            self._inferred = False
            self._store._publish_selection(self._staged | {
                name: sources[name] if name in sources else Graph() for name in self._owners
            })
            self._query_sources = sources
        return self._store._query_selection(query)


def select_values(
    store: ox.Store, query: str, iris: Iterable[str]
) -> list[tuple[str | None, ...]]:
    """Run a SELECT over the union of *iris* in *store*.

    Cells are lexical values, or None when unbound.
    """
    result = store.query(
        query,
        use_default_graph_as_union=False,
        default_graph=[NamedNode(iri) for iri in iris],
    )
    return [
        tuple(None if cell is None else cell.value for cell in row)
        for row in result
    ]


class _OntoenvOxigraphStore:
    """ontoenv graph-store protocol over the shared Oxigraph dataset.

    Each ontology ontoenv holds is one Oxigraph named graph keyed by its
    IRI, so ontoenv's graphs and the instance data live in one store and
    ontoenv's own closure tooling runs against Oxigraph. ``on_change`` is
    fired on any add/remove so the owner can invalidate its cached
    data-graph closure.

    ``excluded_iris`` names the fixed non-source graphs acquirium owns in
    that shared dataset (the query-cache graphs, which never actually live
    here but are excluded defensively). ``is_data_graph`` recognizes every
    other acquirium-owned graph — including source graphs registered after
    this store was constructed — by URI shape rather than a static list.
    ontoenv syncs its catalog from ``graph_ids()``, so anything left in
    there gets catalogued as an ontology — the main data graph and rdflib's
    default graph would otherwise show up as (empty, and with their
    non-absolute IRIs resolved against the cwd) bogus ontologies.
    """

    def __init__(
        self,
        dataset: Dataset,
        on_change: Callable[[], None],
        *,
        excluded_iris: Iterable[URIRef] = (),
        is_data_graph: Callable[[URIRef], bool] = lambda uri: False,
    ) -> None:
        self._ds = dataset
        self._on_change = on_change
        self._excluded = {str(iri) for iri in excluded_iris} | {
            str(DATASET_DEFAULT_GRAPH_ID)
        }
        self._is_data_graph = is_data_graph

    def add_graph(self, iri: str, graph: Graph, overwrite: bool = False) -> None:
        """Install an ontology and invalidate the owner's cache on change."""
        ctx = self._ds.graph(URIRef(iri))
        if len(ctx) and not overwrite:
            _logger.debug("add_graph skip (already populated): %s (%d triples)", iri, len(ctx))
            return
        with timed_debug(_logger, "add_graph load %s (%d triples)", iri, len(graph)):
            _replace_named_graph(self._ds, graph, URIRef(iri))
        self._on_change()

    def get_graph(self, iri: str) -> Graph:
        """Return a detached ontology graph for ontoenv to use in memory."""
        return Graph() + self._ds.graph(URIRef(iri))

    def remove_graph(self, iri: str) -> None:
        graph = self._ds.graph(URIRef(iri))
        if len(graph) == 0:
            return
        graph.remove((None, None, None))
        self._on_change()

    def _ontology_graphs(self) -> list[Graph]:
        return [
            g for g in self._ds.graphs()
            if str(g.identifier) not in self._excluded
            and not self._is_data_graph(g.identifier)
        ]

    def graph_ids(self) -> list[str]:
        return [str(g.identifier) for g in self._ontology_graphs()]

    def size(self) -> dict[str, int]:
        graphs = self._ontology_graphs()
        return {
            "num_graphs": len(graphs),
            "num_triples": sum(len(g) for g in graphs),
        }


class OxigraphGraphStore:
    """Own the asserted RDF, inferred query data, and cached import closure.

    - The source dataset is authoritative. Driver/API writes
      and ontoenv-managed ontology graphs all land there.
    - The query dataset holds the last published inferred data and a separate
      named graph for imported ontology triples.
    - The in-memory dependency cache holds the owl:imports closure delta.
      Rebuilds use it as shapes, and exports can add it to the asserted data.
    """

    def __init__(
        self,
        *,
        store_path: str | Path,
        env_root: str | Path,
        main_graph_uri: URIRef = DEFAULT_MAIN_GRAPH,
        extra_ontology_sources: list[OntologySource] | None = None,
    ):
        # Serializes the public surface below. Oxigraph's own core is
        # thread-safe, but the derived state around it is not: the version
        # counters are plain ints, and refreshing a cache empties a graph
        # before reloading it, so an unguarded reader can observe the gap.
        # Reentrant because read paths (sparql_query, export_graph) refresh
        # those caches themselves. The condition uses this same lock to make
        # derived-cache rebuilding single-flight: one thread builds while
        # fresh readers wait for its complete publication.
        self._lock = RLock()
        self._rebuild_condition = Condition(self._lock)
        # Held by the one selection snapshot that may exist at a time.
        self._selection_lock = Lock()
        self._query_rebuild_in_progress = False
        self._query_rebuild_error: Exception | None = None
        self.store_path = Path(store_path)
        self.env_root = Path(env_root)
        self.store_path.mkdir(parents=True, exist_ok=True)
        self.env_root.mkdir(parents=True, exist_ok=True)
        self.source_store_path = self.store_path / "source"
        self.query_store_path = self.store_path / "query"
        self.source_store_path.mkdir(parents=True, exist_ok=True)
        self.query_store_path.mkdir(parents=True, exist_ok=True)
        _logger.debug(
            "OxigraphGraphStore.__init__: store=%s env_root=%s", self.store_path, self.env_root
        )

        with timed_debug(_logger, "OxigraphGraphStore._open_dataset source=%s", self.source_store_path):
            self.source_dataset, self.source_store_path = self._open_dataset(self.source_store_path)
        with timed_debug(_logger, "OxigraphGraphStore._open_dataset query=%s", self.query_store_path):
            self.query_dataset, self.query_store_path = self._open_dataset(self.query_store_path)

        self.main_graph_uri = main_graph_uri
        self.acquirium_graph_uri = URIRef(ACQUIRIUM_GRAPH_URI)
        self._source_version = self._load_source_version()
        self._closure_version = 0
        self._dependency_graph_cache: Graph | None = None
        self._dependency_graph_closure_version = -1
        self.dependency_query_graph_uri = _DEPENDENCY_QUERY_GRAPH
        self.inferred_data_graph_uri = _INFERRED_DATA_GRAPH
        self._query_cache_source_version = -1
        self._query_cache_closure_version = -1
        self._dependency_query_graph_closure_version = -1
        self._named_graph_cache: dict[str, Graph] = {}
        # Oxigraph holds prefix bindings in memory, so the namespace manager
        # behind /namespace/list is seeded on every open. The canonical
        # bindings go on first and win: the bundled ontologies are loaded as
        # N-Triples, which drops their @prefix declarations, so without this
        # nothing would name unit:, quantitykind: or acquirium's own
        # namespaces and every client would invent its own name for them.
        self._bind_prefixes(CANONICAL_NAMESPACES.namespaces(), override=True)
        # The prefixes that inserted models declared are kept in a file next
        # to the store and bound again here, so a model keeps its names
        # (wbs:P1) across restarts. Everything bound before this point is
        # seeded on every open and does not need saving.
        self._seeded_prefixes = self._bound_prefixes()
        self._saved_prefixes = self._load_saved_prefixes()
        self._bind_prefixes(self._saved_prefixes.items(), override=False)

        # ontoenv writes to the authoritative source dataset. Its callback
        # invalidates the derived views when an ontology changes.
        self._ontoenv_store = _OntoenvOxigraphStore(
            self.source_dataset,
            self._mark_ontology_graph_changed,
            excluded_iris=(
                self.dependency_query_graph_uri,
                self.inferred_data_graph_uri,
            ),
            is_data_graph=self._is_registered_data_graph_uri,
        )
        with timed_debug(_logger, "OntoEnv build env_root=%s", self.env_root):
            self.env, is_warm_start = self._build_ontoenv()
        # Register every bundled ontology whose canonical graph is not
        # actually in the store: parse the TTL, rewrite its declared
        # owl:Ontology IRI to the package's canonical IRI, and add it. On a
        # warm start most graphs are present and skipped — but "the store
        # has graphs" is no proof it has *these* graphs. A store created by
        # an older version, or after a partially failed first run, can carry
        # data graphs while bundled ontologies are missing; every
        # ontology-dependent feature then degrades silently (empty
        # quantity-kind vocabulary, no water/s223 concepts, all text
        # metadata "storing as a plain literal"). So each graph is probed
        # individually instead of trusting the warm-start flag.
        for fname, canonical in BUNDLED_FILES:
            if is_warm_start and self._store_has_graph(canonical):
                continue
            try:
                g = load_bundled_graph(fname, canonical)
                # overwrite: a stale catalog may still list an ontology
                # whose graph content is gone; replacing is idempotent.
                self.env.add(g, overwrite=True, fetch_imports=False)
                _logger.info("ontoenv: registered bundled %s at %s", fname, canonical)
            except Exception as exc:
                _logger.error("ontoenv: failed to load bundled %s: %s", fname, exc)
        # User sources from acquirium.toml. An entry without `rename_to`
        # keeps its declared IRI; with `rename_to`, we rewrite the
        # declared IRI to the canonical key and pass overwrite=True so
        # the user's content replaces whatever graph was previously
        # registered there (typically a bundled one).
        for src in extra_ontology_sources or []:
            try:
                self._add_user_source(src)
            except Exception as exc:
                _logger.warning(
                    "ontoenv: failed to register user ontology source %s: %s",
                    src.source, exc,
                )
        self._commit_dataset(self.source_dataset)
        _logger.debug(
            "OxigraphGraphStore.__init__: ready (main_graph=%s, source_version=%d)",
            self.main_graph_uri, self._source_version,
        )

    # -------------------- ontoenv named-graph access --------------------
    def data_graph(self, source_id: str) -> Graph:
        """Copy one source-owned deployment graph, including an empty graph."""
        with self._lock:
            return Graph() + self.source_dataset.graph(self.source_graph_uri(source_id))

    def transform_sources(self):
        """Source IDs of the published transform output graphs."""
        prefix = str(self.source_graph_uri(DERIVED_SOURCE_PREFIX))
        with self._lock:
            return {
                unquote(str(graph.identifier).removeprefix(SOURCE_GRAPH_PREFIX))
                for graph in self.source_dataset.graphs()
                if str(graph.identifier).startswith(prefix)
                and next(self.source_dataset.store._inner.quads_for_pattern(
                    None, None, None, NamedNode(str(graph.identifier))), None) is not None
            }

    def selection_snapshot(self, desired, staged=None):
        """Capture owners at one revision without copying retained output graphs."""
        self._selection_lock.acquire()
        try:
            with self._lock:
                return _SelectionSnapshot(self, self._source_version, desired, self.transform_sources(), staged)
        except BaseException:
            self._selection_lock.release()
            raise

    def _publish_selection(self, sources):
        """Infer deployment data with ``sources`` in place of the stored ones
        and hold it in the query dataset's selection graph."""
        from acquirium.Metadata import overlay_documents

        with self._lock:
            closure_current = self._dependency_query_graph_closure_version == self._closure_version
        if not closure_current:
            # The selection is queried beside the published dependency graph.
            self._ensure_query_cache_current(wait_for_fresh=True)
        with self._lock:
            data = self._merge_source_data({self.source_graph_uri(source) for source in sources})
            metadata = sources.get(METADATA_SOURCE_ID)
            if metadata is None:
                metadata = self.data_graph(METADATA_SOURCE_ID)
            # The cache is replaced, never changed, so inference may read it unlocked.
            shapes = self._ensure_dependency_cache_current()
        for graph in sources.values():
            data += graph
        overlay_documents(data, metadata)
        inferred = self._build_query_views(data, shapes)
        with self._lock:
            _replace_named_graph(self.query_dataset, inferred, _SELECTION_GRAPH)

    def _query_selection(self, query):
        """Query inferred staged data alongside the published import closure."""
        with self._lock:
            result = self.query_dataset.store._inner.query(
                query, use_default_graph_as_union=False, default_graph=list(_SELECTION_DEFAULT_GRAPHS),
            )
        return _query_result(result)

    def _drop_selection(self):
        with self._lock:
            _replace_named_graph(self.query_dataset, Graph(), _SELECTION_GRAPH)

    def project_transform_sources(self, sources):
        """Install the active plan's output graphs and drop obsolete outputs.

        Return the source generation before and after projection. Equal
        generations mean the projected graphs already matched storage.
        """
        with self._lock:
            revision = self._source_version
            changed = False
            from oxrdflib.store import to_ox

            store = self.source_dataset.store._inner
            for source in sorted(self.transform_sources() | sources.keys()):
                uri = self.source_graph_uri(source)
                name = NamedNode(str(uri))
                # Compare in storage terms. Oxigraph folds simple literals and
                # xsd:string together. A set also collapses duplicate triples
                # from output records without building RDFLib indexes.
                expected = {to_ox((*triple, uri))
                            for triple in sources.get(source, ())}
                count = 0
                for quad in store.quads_for_pattern(None, None, None, name):
                    if quad not in expected:
                        break
                    count += 1
                else:
                    if count == len(expected):
                        continue
                store.clear_graph(name)
                store.extend(expected)
                changed = True
            if changed:
                self._prune_orphan_metadata()
                self._finalize_source_write(affects_closure=False)
            return revision, self._source_version

    def named_graph(self, iri: str) -> Graph:
        """One ontology's own graph, materialized in memory (owl:imports NOT
        followed). Cached per IRI until an ontology graph changes.

        ``env.copy_graph`` does the copy (triples plus namespace bindings)
        Rust-side in one call. The cache then keeps every later read (QUDT
        converter lookups, embedding extraction) in plain rdflib memory.
        """
        with self._lock:
            cached = self._named_graph_cache.get(iri)
            if cached is not None:
                return cached
            copy = self.env.copy_graph(iri)
            self._named_graph_cache[iri] = copy
            return copy

    def select_in_graphs(
        self, query: str, iris: Iterable[str]
    ) -> list[tuple[str | None, ...]]:
        """Run a SELECT natively over the union of named source graphs.

        Nothing is copied into rdflib, which makes this much faster than
        querying ``named_graph`` for large ontologies.
        """
        with self._lock:
            return select_values(self.source_dataset.store._inner, query, iris)

    def copy_graphs(self, iris: Iterable[str]) -> ox.Store:
        """Copy named source graphs into an in-memory Oxigraph store.

        Scan-heavy queries over small graphs run several times faster there
        than against the persisted store; for large graphs the copy costs
        more than it saves.
        """
        memory = ox.Store()
        with self._lock:
            for iri in iris:
                memory.extend(
                    self.source_dataset.store._inner.quads_for_pattern(
                        None, None, None, NamedNode(iri)
                    )
                )
        return memory

# -------------------- source + dependency cache coordination --------------------
    def _source_state_path(self) -> Path:
        return self.source_store_path / "acquirium_source_state.json"

    def _has_persisted_source_graphs(self) -> bool:
        """Return True when the attached Oxigraph store already contains graphs."""
        return any(True for _ in self.source_dataset.graphs())

    def _store_has_graph(self, iri: str) -> bool:
        """One-triple existence probe for a named graph in the source dataset."""
        graph = self.source_dataset.graph(URIRef(iri))
        return next(iter(graph), None) is not None

    def _new_ontoenv(self) -> OntoEnv:
        """Open the environment at ``env_root`` over the shared graph store.

        ``connect`` covers both starts: it creates the catalog under
        ``.ontoenv/`` when there isn't one yet and reopens it when there
        is, reconciling either way against what the graph store currently
        holds. The narrower entry points (``create``, ``open``, ``adopt``)
        each rule out one of those cases, so none of them fit here.
        """
        return OntoEnv.connect(
            str(self.env_root),
            graph_store=self._ontoenv_store,
        )

    def _build_ontoenv(self) -> tuple[OntoEnv, bool]:
        """Build (or restore) the ontoenv environment.

        Returns ``(env, is_warm_start)``. Opening the environment is the
        same call either way, so what this really decides is the flag: a
        warm start means the persisted Oxigraph store already contains
        bundled ontology graphs from a previous run and the caller can skip
        re-adding them. On a cold start — or if the warm-start open raises,
        in which case we retry and treat the result as empty — populating
        the environment is the caller's job.
        """
        can_warm_start = (
            self._source_state_path().exists() and self._has_persisted_source_graphs()
        )
        if can_warm_start:
            try:
                _logger.debug("ontoenv: reopening over the populated store")
                return self._new_ontoenv(), True
            except Exception as exc:
                _logger.warning(
                    "ontoenv: warm start failed; building empty env: %s", exc
                )
        _logger.debug("ontoenv: cold start, building empty env")
        return self._new_ontoenv(), False

    def _add_user_source(self, src: OntologySource) -> None:
        """Register one ``[ontologies] sources`` entry with ontoenv.

        - No ``rename_to``: hand the source to ``env.add`` as-is, letting
          ontoenv key it under its own declared ``owl:Ontology`` IRI.
        - With ``rename_to``: parse the source into an rdflib graph,
          rewrite the declared ontology IRI to the canonical value, and
          add with ``overwrite=True`` so it replaces any pre-existing
          graph at that IRI (typically a bundled one).
        """
        if src.rename_to is None:
            self.env.add(src.source, fetch_imports=False)
            _logger.info("ontoenv: registered %s (no rename)", src.source)
            return
        g = Graph()
        g.parse(src.source)
        declared = next(iter(g.subjects(RDF.type, OWL.Ontology)), None)
        target = URIRef(src.rename_to)
        if declared is not None and str(declared) != str(target):
            rename_ontology_iri(g, URIRef(str(declared)), target)
        elif declared is None:
            # No owl:Ontology in the source — synthesize one so ontoenv
            # registers the graph at the canonical IRI.
            g.add((target, RDF.type, OWL.Ontology))
        self.env.add(g, overwrite=True, fetch_imports=False)
        _logger.info(
            "ontoenv: registered %s at canonical IRI %s (rename applied)",
            src.source, src.rename_to,
        )

    def _load_source_version(self) -> int:
        """Restore the source generation, defaulting to zero without usable state."""
        path = self._source_state_path()
        if not path.exists():
            return 0
        try:
            raw = json.loads(path.read_text())
        except (OSError, ValueError):
            return 0
        value = raw.get("version") if isinstance(raw, dict) else 0
        return int(value) if isinstance(value, int) else 0

    def _write_source_version(self) -> None:
        self._source_state_path().write_text(json.dumps({"version": self._source_version}))

    def _mark_source_changed(self) -> None:
        self._source_version += 1
        self._write_source_version()

    def _mark_ontology_graph_changed(self) -> None:
        self._mark_source_changed()
        self._mark_closure_changed()
        self._named_graph_cache.clear()

    def _invalidate_dependency_cache(self) -> None:
        self._dependency_graph_closure_version = -1

    def _mark_closure_changed(self) -> None:
        # Closure invalidation is narrower than source invalidation: ordinary
        # instance-data writes should not force dependency recomputation.
        self._closure_version += 1
        self._invalidate_dependency_cache()

    def _ensure_dependency_cache_current(self, data=None) -> Graph:
        if self._dependency_graph_closure_version != self._closure_version:
            return self._refresh_dependency_cache(data)
        cached = self._dependency_graph_cache or Graph()
        _logger.debug(
            "_ensure_dependency_cache_current: cache hit (closure_v=%d, %d dep triples)",
            self._closure_version, len(cached),
        )
        return cached

    def _refresh_dependency_cache(self, data=None) -> Graph:
        with timed_debug(_logger, "_refresh_dependency_cache (closure_v=%d)", self._closure_version):
            # owl:imports may be declared by the plant or any source-owned
            # graph, so the whole deployment-data union is the working graph.
            # import_dependencies resolves those imports into it in place (and
            # drops the now-resolved owl:imports triples); keep only the delta
            # it introduced as the dependency/shape cache.
            # Reuse the caller's complete source snapshot under the same
            # lock. Only the closure copy is mutated by import resolution.
            data_graph = self._source_data_graph() if data is None else data
            closure = Graph() + data_graph
            self.env.import_dependencies(closure)
            deps = closure - data_graph
            self._dependency_graph_cache = deps
            self._dependency_graph_closure_version = self._closure_version
        _logger.debug("_refresh_dependency_cache: %d dep triples", len(deps))
        return deps

    def _source_graph_with_dependencies(self) -> Graph:
        """Materialize the export view: source graph plus imported triples."""
        merged = self._source_data_graph()
        merged += self._ensure_dependency_cache_current(merged)
        return merged

    def _query_cache_is_current(self) -> bool:
        return (
            self._query_cache_source_version == self._source_version
            and self._query_cache_closure_version == self._closure_version
        )

    def _snapshot_query_inputs(self) -> tuple[int, int, Graph, Graph]:
        """Capture one consistent data/shapes generation while holding ``_lock``.

        The data graph is fresh. A closure refresh replaces the shapes graph
        wholesale, so inference can hold the previous generation by reference
        after dropping the lock, just as staged selections do.
        """
        with timed_debug(_logger, "derived snapshot data"):
            data = self._source_data_graph()
        with timed_debug(_logger, "derived snapshot shapes"):
            shapes = self._ensure_dependency_cache_current(data)
        return self._source_version, self._closure_version, data, shapes

    def _build_query_views(self, data: Graph, shapes: Graph) -> Graph:
        """Build inferred deployment data outside the store lock."""
        with timed_debug(
            _logger,
            "shifty.infer data=%d triples shapes=%d triples",
            len(data),
            len(shapes),
        ):
            inferred = shifty.infer(data, shapes).graph()

        return inferred

    def _replace_query_graph(self, graph: Graph, graph_uri: URIRef, *, label: str) -> None:
        """Replace one disposable query graph while publication is locked."""
        with timed_debug(_logger, "derived publish %s (%d triples)", label, len(graph)):
            _replace_named_graph(self.query_dataset, graph, graph_uri)

    def _publish_query_views(self, inferred: Graph, shapes: Graph) -> None:
        """Publish inferred data and, when needed, the dependency graph.

        The dependency graph is independent of ordinary data writes. Keeping
        it separate avoids copying and serializing the full ontology/shape
        closure into a second merged graph after every inference rebuild.
        Queries that include dependencies use Oxigraph's native union of the
        two named graphs.
        """

        self._replace_query_graph(inferred, self.inferred_data_graph_uri, label="inferred")
        if self._dependency_query_graph_closure_version != self._closure_version:
            self._replace_query_graph(
                shapes,
                self.dependency_query_graph_uri,
                label="dependencies",
            )
            self._dependency_query_graph_closure_version = self._closure_version
        with timed_debug(_logger, "derived publish commit"):
            self._commit_dataset(self.query_dataset)
        self._query_cache_source_version = self._source_version
        self._query_cache_closure_version = self._closure_version

    def _start_query_rebuild_locked(self) -> None:
        """Start the sole background rebuild owner. Caller holds ``_lock``."""
        if self._query_rebuild_in_progress or self._query_cache_is_current():
            return
        self._query_rebuild_in_progress = True
        self._query_rebuild_error = None
        Thread(target=self._rebuild_query_views, name="acquirium-derived-graph", daemon=True).start()

    def _finish_query_rebuild_locked(self, error: Exception | None) -> None:
        """Retire the rebuild owner and wake waiters. Caller holds ``_lock``."""
        self._query_rebuild_error = error
        self._query_rebuild_in_progress = False
        self._rebuild_condition.notify_all()

    def _rebuild_query_views(self) -> None:
        """Build the latest generation; writes during a build are coalesced."""
        error: Exception | None = None
        retired = False
        try:
            while True:
                with self._lock:
                    source_version, closure_version, data, shapes = self._snapshot_query_inputs()
                inferred = self._build_query_views(data, shapes)
                with self._rebuild_condition:
                    if source_version == self._source_version and closure_version == self._closure_version:
                        # Publishing and retiring the owner must share one lock
                        # acquisition. A write landing between them would see
                        # the in-progress flag still set, skip scheduling its
                        # own rebuild, and strand the cache a generation behind
                        # for every later eventual-consistency read.
                        self._publish_query_views(inferred, shapes)
                        self._finish_query_rebuild_locked(None)
                        retired = True
                        return
                    _logger.debug("derived cache changed during rebuild; coalescing follow-up")
        except Exception as exc:
            error = exc
            _logger.exception("derived cache rebuild failed")
        finally:
            if not retired:
                with self._rebuild_condition:
                    self._finish_query_rebuild_locked(error)

    def _ensure_query_cache_current(self, *, wait_for_fresh: bool) -> None:
        """Ensure a complete cache exists, optionally waiting for the latest one.

        Writes schedule one background rebuild. Eventual callers get the last
        published cache immediately; strict callers wait for the current source
        generation. All callers wait until the first cache is published.
        """
        with self._rebuild_condition:
            if self._query_cache_is_current():
                return
            self._start_query_rebuild_locked()
            if self._query_cache_source_version >= 0 and not wait_for_fresh:
                return
            while self._query_rebuild_in_progress:
                self._rebuild_condition.wait()
            if self._query_cache_is_current():
                return
            if self._query_rebuild_error is not None:
                raise RuntimeError("derived cache rebuild failed") from self._query_rebuild_error
            raise RuntimeError("derived cache remained stale after rebuild")

    def _apply_graph_write(self, incoming: Graph, *, target: Graph, replace: bool) -> Graph:
        """Apply a parsed graph write to one registered source graph."""
        if replace:
            target.remove((None, None, None))
        for triple in incoming:
            target.add(triple)
        # Prefix bindings declared in the incoming Turtle/RDF (rdflib's parser
        # populates incoming.namespace_manager from `@prefix` directives) so
        # they survive into the stores that back the public /namespace/list
        # endpoint. A model keeps the name its author chose for its own
        # vocabulary, but never renames a canonical namespace.
        self._bind_prefixes(incoming.namespaces(), override=False, target=target)
        self._save_prefixes()
        return target

    def _prefix_file(self) -> Path:
        return self.store_path / "acquirium_prefixes.json"

    def _bound_prefixes(self) -> dict[str, str]:
        # the fake datasets in the unit tests have no namespace manager
        nm = getattr(self.query_dataset, "namespace_manager", None)
        if nm is None:
            return {}
        return {str(prefix): str(namespace) for prefix, namespace in nm.namespaces()}

    def _load_saved_prefixes(self) -> dict[str, str]:
        try:
            saved = json.loads(self._prefix_file().read_text())
        except (OSError, ValueError):
            return {}
        if not isinstance(saved, dict):
            return {}
        return {str(prefix): str(namespace) for prefix, namespace in saved.items()}

    def _save_prefixes(self) -> None:
        """Write the prefixes that models declared, when they changed."""
        # a store that the unit tests assemble without __init__ has no file
        seeded = getattr(self, "_seeded_prefixes", None)
        if seeded is None:
            return
        declared = {
            prefix: namespace
            for prefix, namespace in self._bound_prefixes().items()
            if seeded.get(prefix) != namespace
            and not _GENERATED_PREFIX.match(prefix)
        }
        if declared == self._saved_prefixes:
            return
        try:
            # Atomic, so a crash never leaves a torn file that loads as no bindings.
            write_atomic(self._prefix_file(), json.dumps(declared, indent=2, sort_keys=True).encode())
            self._saved_prefixes = declared
        except OSError:
            _logger.warning("could not save prefix bindings to %s", self._prefix_file(), exc_info=True)

    def _bind_prefixes(
        self,
        bindings: Iterable[tuple[str, URIRef]],
        *,
        override: bool,
        target: Graph | None = None,
    ) -> None:
        """Bind *bindings* on the namespace manager behind /namespace/list, and
        on *target* when a write supplied one. Generated names are skipped."""
        # the fake datasets in the unit tests have no namespace manager
        nm = getattr(self.query_dataset, "namespace_manager", None)
        for prefix, namespace in bindings:
            if _GENERATED_PREFIX.match(str(prefix)):
                continue
            for binder in (nm, target):
                if binder is None:
                    continue
                try:
                    binder.bind(
                        str(prefix), URIRef(namespace), override=override, replace=override
                    )
                except Exception:
                    _logger.debug(
                        "namespace bind failed for %s=%s", prefix, namespace, exc_info=True
                    )

    def _is_registered_data_graph_uri(self, uri: URIRef) -> bool:
        """Recognize an acquirium-owned deployment data graph by its URI shape.

        Separates deployment data from ontoenv-managed ontology graphs in the
        shared source dataset without tracking ownership as separate state:
        the plant and acquirium graphs are fixed URIs, and every source graph
        lives under ``SOURCE_GRAPH_PREFIX``.
        """
        s = str(uri)
        return (
            s == str(self.main_graph_uri)
            or s == str(self.acquirium_graph_uri)
            or s.startswith(SOURCE_GRAPH_PREFIX)
        )

    def _registered_data_graph(self, graph_uri: URIRef | None) -> Graph:
        """Return a writable registered graph; default to the plant graph."""
        target_uri = graph_uri or self.main_graph_uri
        if not self._is_registered_data_graph_uri(target_uri):
            raise ValueError(f"graph is not a registered data input: {target_uri}")
        return self.source_dataset.graph(target_uri)

    def _finalize_source_write(self, *, affects_closure: bool) -> None:
        """Persist a write, mark derived state stale, and schedule its rebuild."""
        self._commit_dataset(self.source_dataset)
        self._mark_source_changed()
        if affects_closure:
            self._mark_closure_changed()
        self._start_query_rebuild_locked()

    def graph_status(self) -> dict[str, int | bool]:
        """Return the source generation and the state of its derived cache."""
        with self._lock:
            return {
                "source_version": self._source_version,
                "published_version": self._query_cache_source_version,
                "is_current": self._query_cache_is_current(),
                "rebuild_in_progress": self._query_rebuild_in_progress,
            }

    def refresh_union(self, snapshot_path: str | Path | None = None) -> dict[str, int]:
        """Refresh inferred query views from all data graphs and shape graphs."""
        # Do not hold the store lock while inference runs: the single-flight
        # coordinator owns publication, while writes may continue during the
        # expensive build.
        self._ensure_query_cache_current(wait_for_fresh=True)
        with self._lock:
            source_data = self._source_data_graph()
            dependencies = self._ensure_dependency_cache_current()
            if snapshot_path:
                snapshot_path = Path(snapshot_path)
                snapshot_path.parent.mkdir(parents=True, exist_ok=True)
                merged = Graph() + source_data
                merged += dependencies
                merged.serialize(destination=str(snapshot_path), format="turtle")
            return {
                "main_triples": len(source_data),
                "union_triples": len(source_data) + len(dependencies),
            }

    # -------------------- SPARQL surface --------------------
    @contextmanager
    def current_query_view(self):
        """Keep successive queries on one fresh inferred graph revision."""
        with self._lock:
            self._ensure_query_cache_current(wait_for_fresh=True)
            yield self._query_cache_source_version

    def _query_default_graphs(
        self, include_dependencies: bool, *, wait_for_fresh: bool
    ) -> list[NamedNode]:
        """Select current named graphs for a query's default graph."""
        self._ensure_query_cache_current(wait_for_fresh=wait_for_fresh)
        return list(_QUERY_DEFAULT_GRAPHS if include_dependencies else _QUERY_DEFAULT_GRAPHS[:1])

    def sparql_query(
        self,
        query: str,
        include_dependencies: bool = True,
        *,
        wait_for_fresh: bool = False,
    ) -> dict:
        """Return rows from the published query view as Python values and RDF terms."""
        _logger.debug("sparql_query dependencies=%s query=%s", include_dependencies, query)
        # Take Oxigraph's repeatable-read snapshot while publication is locked.
        # Publication clears then reloads its named graph, so starting a
        # query outside this short critical section could select that empty
        # intermediate state. Result iteration remains outside the lock.
        default_graphs = self._query_default_graphs(
            include_dependencies, wait_for_fresh=wait_for_fresh
        )
        with timed_debug(_logger, "sparql_query dependencies=%s", include_dependencies):
            dataset = self.query_dataset
            with timed_debug(_logger,"sparql_query--oxi query time:"):
                with self._lock:
                    result = dataset.store._inner.query(
                        query,
                        use_default_graph_as_union=False,
                        default_graph=default_graphs,
                    )
            with timed_debug(_logger,"sparql_query--output processing:"):
                out = _query_result(result)
        _logger.debug("sparql_query: %d rows", len(out["rows"]))
        return out

    def sparql_query_json(
        self,
        query: str,
        include_dependencies: bool = True,
        *,
        wait_for_fresh: bool = False,
    ) -> bytes | None:
        """Serialize SELECT/ASK results in PyOxyGraph without RDFLib conversion.

        Graph result forms return ``None`` because SPARQL results JSON does not
        represent RDF triples.
        """
        default_graphs = self._query_default_graphs(
            include_dependencies, wait_for_fresh=wait_for_fresh
        )
        with timed_debug(_logger, "sparql_query_json dependencies=%s", include_dependencies):
            with self._lock:
                result = self.query_dataset.store._inner.query(
                    query,
                    use_default_graph_as_union=False,
                    default_graph=default_graphs,
                )
            if not isinstance(result, (ox.QuerySolutions, ox.QueryBoolean)):
                return None
            serialized = result.serialize(format=ox.QueryResultsFormat.JSON)
            return bytes(serialized) if serialized is not None else None

    def sparql_query_serialized(
        self,
        query: str,
        include_dependencies: bool = True,
        *,
        wait_for_fresh: bool = False,
        results_format: ox.QueryResultsFormat = ox.QueryResultsFormat.JSON,
        graph_format: ox.RdfFormat = ox.RdfFormat.TURTLE,
    ) -> tuple[bytes, str]:
        """Run a query and return a standards-format SPARQL protocol body.

        The derived inferred graph is the default dataset. ``include_dependencies`` adds
        the resolved ontology/shape closure, and ``wait_for_fresh`` selects
        Acquirium's strict-versus-published cache behavior before the query's
        normal Oxigraph repeatable-read snapshot is taken.
        """
        default_graphs = self._query_default_graphs(
            include_dependencies, wait_for_fresh=wait_for_fresh
        )
        with self._lock:
            result = self.query_dataset.store._inner.query(
                query,
                use_default_graph_as_union=False,
                default_graph=default_graphs,
            )
        if isinstance(result, (ox.QuerySolutions, ox.QueryBoolean)):
            serialized = result.serialize(format=results_format)
            return bytes(serialized), results_format.media_type
        if isinstance(result, ox.QueryTriples):
            serialized = result.serialize(format=graph_format)
            return bytes(serialized), graph_format.media_type
        raise ValueError(f"Unexpected query result: {result!r}")

    def sparql_update(self, update: str, *, graph_uri: URIRef | None = None) -> dict:
        """Apply an update to a registered source graph and schedule inference."""
        _logger.debug("sparql_update: %s", update.replace("\n", " ")[:200])
        with self._lock, timed_debug(_logger, "sparql_update"):
            target = self._registered_data_graph(graph_uri)
            # Update text does not say what it touches; compare the triples
            # that drive the closure instead, so an instance-data update does
            # not force the ontology closure to be recomputed.
            before = _closure_triples(target)
            target.update(update)
            affects_closure = _closure_triples(target) != before
            # Only a removal from another graph can orphan metadata; writes
            # to the metadata graph itself (insert_metadata) check their
            # subjects before they are sent.
            if (target.identifier != self.source_graph_uri(METADATA_SOURCE_ID)
                    and _REMOVING_UPDATE.search(update)):
                self._prune_orphan_metadata()
            self._finalize_source_write(affects_closure=affects_closure)
        return {"message": "update applied", "changed": True}

    def metadata_update(self, update: str, *, graph_uri: URIRef) -> None:
        """Apply a graph-qualified experiment metadata update natively.

        rdflib's SPARQL parser is superlinear in update size, so a delivery
        batch runs on Oxigraph's engine as one atomic update. Experiment
        documents never carry owl:imports or owl:Ontology triples, so the
        import closure is left alone. ``update`` writes only ``graph_uri``.
        """
        self.update_graphs(update, graph_uris=[graph_uri])

    def update_graphs(self, update: str, *, graph_uris) -> None:
        """Apply one graph-qualified update to several data graphs at once.

        Oxigraph runs the whole update, every operation in it, as one
        transaction: an update that fails, or a process that stops during
        it, leaves every graph as it was. A unit correction uses this to
        remove a unit from each graph that asserted it and write the
        correction in the same step (``Server/units.py``). ``update`` must
        write only ``graph_uris``, each a registered data graph, and none of
        the triples that drive the import closure, which is left alone.
        Raises ``ValueError`` for a graph that is not a data input, before
        anything is written.
        """
        with self._lock, timed_debug(_logger, "update_graphs"):
            for graph_uri in graph_uris:
                self._registered_data_graph(graph_uri)
            self.source_dataset.store._inner.update(update)
            self._prune_orphan_metadata()
            self._finalize_source_write(affects_closure=False)

    def metadata_documents(self, subjects):
        """Read authoritative documents from source quads, without inference."""
        from acquirium.Metadata import scan_documents
        with self._lock:
            return scan_documents(self.source_dataset.store._inner, subjects)

    def stream_registration(self, reference: str) -> dict[str, Any]:
        """What deleting one stream reference removes from the data graphs,
        and what it leaves, read from asserted quads without inference.

        Looks up only quads with the reference, or a point linked to it, as
        subject, or the reference as the object of a link, through the
        store's indexes; nothing is traversed. Returns:

        - ``remove``: the quads to delete, ``(graph, s, p, o)`` as rdflib
          terms: every triple about the reference node, every
          ``hasExternalReference`` link to it, and every triple about its
          generated point (``<reference>__point``) when nothing else uses
          that point;
        - ``points``: each point linked to the reference, with ``generated``,
          ``removed``, and the other references (``shared_with``) or
          subjects (``referenced_by``) that keep it.

        A plant property linked to the stream keeps its own triples; only
        the link goes.
        """
        ref = NamedNode(reference)
        generated = f"{reference}__point"
        with self._lock:
            store = self.source_dataset.store._inner

            def data_quads(subject=None, predicate=None, obj=None):
                return [quad for quad in store.quads_for_pattern(subject, predicate, obj, None)
                        if isinstance(quad.graph_name, NamedNode)
                        and self._is_registered_data_graph_uri(URIRef(quad.graph_name.value))]

            remove = data_quads(ref)
            links = data_quads(None, NamedNode(str(HAS_EXTERNAL_REFERENCE)), ref)
            remove += links
            points = []
            for point in dict.fromkeys(quad.subject for quad in links):
                others = sorted({quad.object.value for quad in data_quads(point, NamedNode(str(HAS_EXTERNAL_REFERENCE)))
                                 if quad.object != ref})
                users = sorted({quad.subject.value for quad in data_quads(None, None, point)
                                if quad.subject != point})
                own = isinstance(point, NamedNode) and point.value == generated
                removed = own and not others and not users
                if removed:
                    remove += data_quads(point)
                points.append({"uri": point.value, "generated": own, "removed": removed,
                               "shared_with": others, "referenced_by": users})
            found = list(dict.fromkeys(remove))
        return {
            "remove": [(URIRef(quad.graph_name.value), from_ox(quad.subject), from_ox(quad.predicate),
                        from_ox(quad.object)) for quad in found],
            "points": points,
        }

    def remove_quads(self, quads) -> int:
        """Delete ``(graph, s, p, o)`` quads from data graphs as one source
        change, then prune metadata left without a subject. Quads already
        gone are skipped, so a repeated removal changes nothing. Returns how
        many were removed."""
        from oxrdflib.store import to_ox

        removed = 0
        with self._lock, timed_debug(_logger, "remove_quads"):
            store = self.source_dataset.store._inner
            for graph, subject, predicate, obj in quads:
                if not self._is_registered_data_graph_uri(graph):
                    raise ValueError(f"graph is not a registered data input: {graph}")
                quad = ox.Quad(to_ox(subject), to_ox(predicate), to_ox(obj), NamedNode(str(graph)))
                if quad in store:
                    store.remove(quad)
                    removed += 1
            if removed:
                self._prune_orphan_metadata()
                self._finalize_source_write(affects_closure=False)
        return removed

    def metadata_triples(self, subjects, *, graph_uri):
        """Read asserted declaration semantics without waiting for inference."""
        from acquirium.Metadata import scan_subject_triples
        with self._lock:
            return scan_subject_triples(self.source_dataset.store._inner, subjects, graph_uri)

    def asserted_values(self, subjects) -> dict[str, list[list[str]]]:
        """What the data graphs other than the metadata graph say about nodes.

        ``{subject: [[predicate, value, source_id], ...]}``, read from the
        source quads without inference. It tells a value the plant model or
        a stream registration wrote from one ``insert_metadata`` wrote, which
        the query view cannot: there the graphs are one.
        """
        from urllib.parse import unquote

        from pyoxigraph import NamedNode

        metadata_graph = str(self.source_graph_uri(METADATA_SOURCE_ID))
        owners = {str(self.main_graph_uri): PLANT_SOURCE_ID}
        found: dict[str, list[list[str]]] = {}
        with self._lock:
            store = self.source_dataset.store._inner
            for subject in subjects:
                rows = found.setdefault(str(subject), [])
                for quad in store.quads_for_pattern(NamedNode(str(subject)), None, None, None):
                    graph = getattr(quad.graph_name, "value", None)
                    if graph is None or graph == metadata_graph:
                        continue
                    if graph.startswith(SOURCE_GRAPH_PREFIX):
                        owner = unquote(graph[len(SOURCE_GRAPH_PREFIX):])
                    elif graph in owners:
                        owner = owners[graph]
                    else:
                        continue
                    rows.append([quad.predicate.value, quad.object.value, owner])
        return found

    def flush_metadata(self):
        """Persist source writes before the recording ledger acknowledges them."""
        with self._lock:
            self.source_dataset.store._inner.flush()

    def clear_graphs(self, graph_uris: Iterable[URIRef | str] = (), *, prefix: str | None = None) -> int:
        """Empty data graphs in one write: the given ones and, with ``prefix``,
        every registered data graph whose URI starts with it. Returns how many
        graphs held triples."""
        with self._lock:
            targets = {URIRef(uri) for uri in graph_uris}
            if prefix is not None:
                targets.update(
                    context.identifier for context in self.source_dataset.graphs()
                    if str(context.identifier).startswith(prefix)
                )
            cleared, affects_closure = 0, False
            for uri in targets:
                target = self._registered_data_graph(uri)
                if not len(target):
                    continue
                affects_closure = affects_closure or bool(_closure_triples(target))
                target.remove((None, None, None))
                cleared += 1
            if cleared:
                self._prune_orphan_metadata()
                self._finalize_source_write(affects_closure=affects_closure)
        return cleared

    def _prune_orphan_metadata(self) -> None:
        """Cascade: metadata lives as long as the node it describes."""
        try:
            prune_orphan_metadata(self.source_dataset, self.source_graph_uri(METADATA_SOURCE_ID))
        except Exception:
            _logger.warning("metadata pruning failed", exc_info=True)

    def validate(self) -> dict[str, str | bool]:
        """Validate the full data union against the ontology shape closure.

        Shifty runs SHACL-AF inference before validation by default, so this
        uses the same effective data and shape inputs as the inferred cache.
        """
        # Snapshot under the lock, then validate outside it. SHACL over a large
        # plant model runs long enough that holding ``_lock`` for the whole call
        # would stall every concurrent query and write, since the rebuild
        # condition shares this lock. Mirrors the inferred cache's build path.
        with self._lock:
            _, _, data, shapes = self._snapshot_query_inputs()
        with timed_debug(_logger, "shifty.validate"):
            # No ontology closure means no shapes. shifty rejects an empty
            # shapes graph; None validates against any shapes in the data.
            conforms, report_graph, results_text = shifty.validate(
                data,
                shapes if len(shapes) else None,
                graph_mode="union",
            )
        return {
            "conforms": bool(conforms),
            "report": report_graph.serialize(format="turtle"),
            "results_text": results_text,
        }

    def export_graph(self, *, include_dependencies: bool = True, format: str = "turtle") -> str:
        """Serialize all deployment data, optionally with ontology dependencies.

        ``include_dependencies=False`` includes every registered source-owned
        graph and Acquirium's managed deployment data. ``True`` adds the resolved
        ontology/shape closure.
        """
        fmt = (format or "turtle").lower()
        with self._lock:
            graph = self._source_graph_with_dependencies() if include_dependencies else self._source_data_graph()
            return graph.serialize(format=fmt)

    def insert_graph(self, content: str | bytes | Graph, *, format: str = "turtle", replace: bool = False,
                     graph_uri: URIRef | None = None,
                     check: Callable[[Graph], None] | None = None) -> dict[str, int | bool]:
        """Parse incoming graph data and merge (or replace) into one data graph.
        format: turtle | n3 | xml | trix

        ``graph_uri`` must be one of the graph registry's data inputs. Omitting
        it preserves the legacy behavior of writing the plant graph.
        ``check`` sees the parsed triples before anything is written, and
        refuses the whole insert by raising.
        """

        fmt = (format or "turtle").lower()
        incoming = Graph()
        if isinstance(content, Graph):
            incoming = content
        else:
            with timed_debug(_logger, "insert_graph parse fmt=%s", fmt):
                if fmt == "trix":
                    # TriX holds named graphs, which a Graph parse drops
                    # silently. Merge every graph into the one being written.
                    dataset = Dataset()
                    dataset.parse(data=content, format=fmt)
                    for s, p, o, _ in dataset.quads((None, None, None, None)):
                        incoming.add((s, p, o))
                else:
                    incoming.parse(data=content, format=fmt)
        _logger.debug("insert_graph: %d incoming triples (replace=%s)", len(incoming), replace)
        if check is not None:
            check(incoming)

        # Parsing stays outside the lock: `incoming` is thread-local and this is
        # the expensive part of the call.
        affects_closure = replace or _graph_affects_closure(incoming)
        with self._lock:
            with timed_debug(_logger, "insert_graph merge into data graph (replace=%s, affects_closure=%s)", replace, affects_closure):
                target = self._registered_data_graph(graph_uri)
                self._apply_graph_write(
                    incoming, target=target, replace=replace,
                )
                if replace:
                    self._prune_orphan_metadata()
                self._finalize_source_write(affects_closure=affects_closure)
        return {
            "replaced": replace,
            "changed": True,
        }

    def namespace_manager(self) -> NamespaceManager :
        return self.query_dataset.namespace_manager
    
    # -------------------- helpers --------------------
    def source_graph_uri(self, source_id: str) -> URIRef:
        """Get the data graph for one driver or metadata source."""
        return _compute_source_graph_uri(source_id, plant_graph_uri=str(self.main_graph_uri))

    def _source_data_graph(self) -> Graph:
        """Materialize deployment data with explicit user metadata overrides."""
        from acquirium.Metadata import overlay_documents

        merged = self._merge_source_data()
        overlay_documents(merged, self.source_dataset.graph(self.source_graph_uri(METADATA_SOURCE_ID)))
        return merged

    def _merge_source_data(self, exclude=()) -> Graph:
        """Copy the asserted data graphs, leaving selected owners out for staging."""
        merged = Graph()
        for context in self.source_dataset.graphs():
            if context.identifier not in exclude and self._is_registered_data_graph_uri(context.identifier):
                merged += context
        return merged

    @staticmethod
    def _commit_dataset(dataset: Dataset) -> None:
        try:
            dataset.commit()
        except Exception:
            # Oxigraph's commit is a no-op but keep for forward compatibility.
            pass

    def close(self) -> None:
        """Wait for an active rebuild before closing ontology and store handles."""
        _logger.debug("OxigraphGraphStore.close")
        # A rebuild owns snapshots only while it is running, but its final
        # publication writes the query dataset. Do not close that dataset out
        # from under the sole background rebuild owner.
        with self._rebuild_condition:
            while self._query_rebuild_in_progress:
                self._rebuild_condition.wait()
        with self._lock:
            # ontoenv holds an exclusive lock on .ontoenv/store.lock for the
            # life of the environment, so it has to be released before the
            # next open — otherwise reopening the same env_root (tests, or a
            # restart within one process) fails to acquire it.
            try:
                self.env.close()
            except Exception:
                pass
            for dataset in (self.source_dataset, self.query_dataset):
                try:
                    dataset.close()
                except Exception:
                    pass

    # -------------------- internal: store bootstrap --------------------
    @staticmethod
    def _open_dataset(path: Path) -> tuple[Dataset, Path]:
        """Open an Oxigraph-backed Dataset at *path*.

        RocksDB's LOCK file is what stops two processes from opening the same
        store and corrupting it, so a lock error is fatal: removing the lock or
        diverting to a scratch store would turn a startup failure into silent
        corruption or silent data loss.
        """
        dataset = Dataset(store="Oxigraph", default_union=False)
        try:
            dataset.open(str(path))
        except OSError as exc:
            raise RuntimeError(
                f"Cannot open Oxigraph store at {path}: {exc}. "
                "Another Acquirium process is most likely already using this store "
                "(the DuckDB and Oxigraph backends allow a single process only). "
                "Stop it, or point this server at a different data directory."
            ) from exc
        return dataset, path

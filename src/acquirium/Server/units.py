"""Unit corrections of streams and the properties they read.

A unit says how a stream's raw numbers are read. A correction replaces that
statement for the stream's whole history and its future readings. It never
rewrites a stored value and never converts at ingest. Presentation in another
unit is a read option, and persistent normalization is a canonical transform.
See ``docs/explanation/units.md``, "Correcting a unit".

Where the unit lives. Reads take a stream's unit from its reference
(``<stream> qudt:hasUnit``), else from the property it measures
(``<property> qudt:hasUnit``). A correction writes where it changes this
stream and nothing else:

- a stream registered on its own has a property only it reads (the
  generated ``<stream>__point``), so the unit is written there;
- a stream on a shared or plant property gets its own unit on its reference,
  which must convert to the property's, as registration requires. Clearing
  it falls back to the property's unit, so a stream on a property with a
  unit cannot be cleared; change the property instead;
- a property names every stream that reads its unit, and its unit is
  corrected for all of them. A unit the plant model asserts is changed in
  the plant model, not here.

The previous unit is removed from every graph that asserted it: the
registration's source graph as well as the metadata graph, so no earlier
assertion comes back when an overlay is removed. The new unit, and on each
affected stream reference a correction record (``acq:unitCorrection``, the
unit or ``acq:NoUnit``, with when and the unit it replaced), go to the
metadata graph. The record is what keeps a correction authoritative when a
driver registers the stream again with another unit (``Registrar``).

Interruption. The removals and the new unit and record are one update, one
transaction in the graph store (``_write``): after a failure or a restart a
stream has either its old unit and record or the corrected ones. Derived
values follow by recompiling the transforms against the graph, which
``semantic_update`` does after the correction, which a retry repeats even
when it finds the unit already corrected and changes nothing, and which a
restart does (``Transforms.recover``). Graph writers that could assert a
unit on the same node (registration, graph inserts and updates) hold the
transforms lock, as a correction does, so the graphs it removes the unit
from are all of them.

Recorded data. A correction of a stream with stored readings needs
``relabel=True``. The check holds the streams' write gate
(``StreamLifecycle.holding``): new writes wait and admitted ones reach the
engine, so a first reading is either seen by the check or written after the
correction. The transform recompile that follows reads the corrected unit,
and transforms whose input conversion changed recalculate.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from rdflib import Literal, URIRef
from rdflib.namespace import XSD

from acquirium.graph_reads import builtin_removal
from acquirium.internals.internals_namespaces import ACQUIRIUM_NS, HAS_UNIT
from acquirium.Storage.graph_registry import METADATA_SOURCE_ID, PLANT_SOURCE_ID

#: The correction record on a stream reference: the unit it is read in, or
#: ``NO_UNIT`` for an explicit clear.
UNIT_CORRECTION = ACQUIRIUM_NS.unitCorrection
UNIT_CORRECTED_FROM = ACQUIRIUM_NS.unitCorrectedFrom
UNIT_CORRECTED_AT = ACQUIRIUM_NS.unitCorrectedAt
NO_UNIT = ACQUIRIUM_NS.NoUnit


class RelabelRequired(ValueError):
    """A unit correction of streams with stored readings, without ``relabel=True``."""


class NoStreams(ValueError):
    """A correction of a node that is neither a stream nor a property with
    streams. ``insert_metadata`` writes such a node's unit as ordinary
    metadata."""


def _unit(value) -> str | None:
    """A correction record's unit: a URI, or None for ``NO_UNIT``."""
    return None if value is None or str(value) == str(NO_UNIT) else str(value)


def corrections(manager, refs) -> dict[str, str | None]:
    """``{stream: unit or None}`` for the streams among ``refs`` whose unit
    an explicit correction set or cleared."""
    refs = sorted(set(map(str, refs)))
    if not refs:
        return {}
    found = {}
    for i in range(0, len(refs), 500):
        values = " ".join(f"<{ref}>" for ref in refs[i:i + 500])
        rows = manager.graph_store.sparql_query(
            f"SELECT ?s ?u WHERE {{ VALUES ?s {{ {values} }} ?s <{UNIT_CORRECTION}> ?u }}",
            include_dependencies=False, wait_for_fresh=True)["rows"]
        found.update({str(ref): _unit(unit) for ref, unit in rows})
    return found


def correct(manager, node: str, unit: str | None, *, relabel: bool = False) -> dict[str, Any]:
    """Correct the unit of a stream, or of a property and the streams that
    read it; ``unit=None`` clears it. Call under the transforms lock.

    Returns ``{"changed", "target", "streams", "before", "after",
    "recorded"}``: the node written, the streams whose reading changed, the
    unit URIs before and after, and how many of those streams had stored
    readings. An equivalent unit changes nothing. Raises ``ValueError`` for
    a node with no stream, an unknown unit or a correction the graph does
    not allow, and ``RelabelRequired`` for stored readings without
    ``relabel``; either way nothing is written.
    """
    if not isinstance(relabel, bool):
        raise TypeError("relabel must be True or False")
    node = str(node)
    manager._current_refs()
    target, streams, shared = _target(manager, node)
    after = None
    if unit is not None:
        from acquirium.registration import ManagerReads

        after = ManagerReads(manager).resolve_property_metadata({"unit": unit}).get("unit")
        if after is None:
            raise ValueError(f"could not resolve unit {unit!r}")
        after = str(after)
    before = _effective(manager, streams[0]) if streams else _held(manager, target)
    result = {"changed": False, "target": target, "streams": streams, "before": before, "after": after,
              "recorded": 0}
    if after == before:
        return result
    owners = _owners(manager, target)
    if PLANT_SOURCE_ID in owners:
        raise ValueError(f"<{target}> has its unit from the plant model; change it in the plant model")
    if shared is not None:
        if after is None:
            raise ValueError(f"stream <{node}> reads the unit of <{shared[0]}>, {shared[1]}; a stream on it "
                             "cannot have no unit. Correct the property's unit instead")
        if after != shared[1] and not manager.get_conversion_factors(after, shared[1])["compatible"]:
            raise ValueError(f"<{after}> does not convert to <{shared[1]}>, the unit of <{shared[0]}> that "
                             f"stream <{node}> is on")
    if node in manager._point_refs and after is not None:
        # Streams on the property with a unit of their own keep it, and
        # it must still convert to the property's, as registration requires.
        for ref in sorted(manager._point_refs[node]):
            own = sorted(str(unit) for _, unit in manager._stream_units.get(ref, ()) if unit is not None)
            if own and own[0] != after and not manager.get_conversion_factors(own[0], after)["compatible"]:
                raise ValueError(f"stream <{ref}> on <{node}> is stored in <{own[0]}>, which does not convert "
                                 f"to <{after}>; correct that stream first")
    with manager.lifecycle.holding(streams):
        recorded = _recorded(manager, streams)
        if recorded and not relabel:
            raise RelabelRequired(
                f"{len(recorded)} of the {len(streams)} stream(s) whose unit changes have stored readings, "
                f"recorded as {_text(before)}. Pass relabel=True to read all of them as {_text(after)}; "
                "the stored values stay as they are")
        _write(manager, target, streams, owners, before=before, after=after,
               own=after if shared is None or after != shared[1] else None)
    manager._sync_stream_refs_from_graph()
    return {**result, "changed": True, "recorded": len(recorded)}


def _text(unit):
    return f"<{unit}>" if unit is not None else "no unit"


def _target(manager, node):
    """The node a correction writes, the streams it changes, and for a
    stream on a shared property, ``(property, unit)``."""
    refs, points = manager._stream_refs, manager._point_refs
    if node in refs:
        properties = sorted(p for p, members in points.items() if node in members)
        generated = f"{node}__point"
        if properties in ([], [generated]):
            return generated, [node], None
        if len(properties) > 1:
            raise ValueError(f"stream <{node}> is on several properties ({', '.join(properties)}); "
                             "correct one property's unit instead")
        unit = _held(manager, properties[0])
        return node, [node], (properties[0], unit) if unit is not None else None
    if node in points:
        # Streams with their own unit do not read the property's.
        streams = sorted(ref for ref in points[node]
                         if not any(own for _, own in manager._stream_units.get(ref, ())))
        return node, streams, None
    raise NoStreams(f"<{node}> is neither a stream nor a property with streams; "
                    "use insert_metadata for other nodes")


def _held(manager, node):
    rows = manager.graph_store.sparql_query(f"SELECT ?u WHERE {{ <{node}> <{HAS_UNIT}> ?u }}",
                                            include_dependencies=False, wait_for_fresh=True)["rows"]
    units = sorted(str(row[0]) for row in rows)
    return units[0] if units else None


def _effective(manager, ref):
    """The unit a stream is read in: its own, else its property's."""
    units = manager._stream_units.get(ref, set())
    own = sorted(str(stream) for _, stream in units if stream is not None)
    if own:
        return own[0]
    shared = sorted(str(prop) for prop, _ in units if prop is not None)
    return shared[0] if shared else None


def _owners(manager, node):
    """The sources whose graphs assert a unit on ``node``, other than the
    metadata graph."""
    from acquirium.Client.explore.attributes import REGISTRY, raw_predicate

    predicates = {*REGISTRY["unit"].predicates, raw_predicate("unit")}
    rows = manager.graph_store.asserted_values([node]).get(node, [])
    return {owner for predicate, _, owner in rows if predicate in predicates}


def _recorded(manager, streams):
    """The streams among ``streams`` with a stored reading, once every
    admitted write has published."""
    from escapement import Receipt

    if not streams:
        return []
    accepted = manager.core.engine.status()["accepted"]
    snapshot = (manager.core.engine.snapshot(after=Receipt(accepted), derived=False)
                if accepted else manager.core.engine.snapshot())
    # The gate still excludes new writes. One physical extent query covers
    # text and numeric rows, including streams shared by a property.
    return [row["stream"] for row in snapshot.extent(list(streams)) if row["count"] > 0]


def _write(manager, target, streams, owners, *, before, after, own):
    """Remove the unit every source asserted on ``target`` and write the
    correction to the metadata graph: ``own`` on ``target`` and a record on
    each stream.

    One update of every graph it touches, which the graph store applies as
    one transaction (``GraphStore.update_graphs``): a correction that fails,
    or a process that stops during it, leaves the stream as it was, with its
    old unit and no new record, never with its unit removed and nothing in
    its place. The removals are scoped to each owner's graph, so a stream
    on a shared property changes alone.
    """
    store = manager.graph_store
    metadata = store.source_graph_uri(METADATA_SOURCE_ID)
    graphs = [store.source_graph_uri(owner) for owner in sorted(owners | {METADATA_SOURCE_ID})]
    operations = [builtin_removal({target: ["unit"]}, graph=str(graph)) for graph in graphs]
    operations += [f"DELETE WHERE {{ GRAPH <{metadata}> {{ <{ref}> <{predicate}> ?o }} }}"
                   for ref in streams for predicate in (UNIT_CORRECTION, UNIT_CORRECTED_FROM, UNIT_CORRECTED_AT)]
    now = Literal(datetime.now(timezone.utc).isoformat(), datatype=XSD.dateTime)
    triples = [f"<{target}> <{HAS_UNIT}> <{own}> ." if own is not None else ""]
    for ref in streams:
        triples += [f"<{ref}> <{UNIT_CORRECTION}> <{after or NO_UNIT}> .",
                    f"<{ref}> <{UNIT_CORRECTED_FROM}> <{before or NO_UNIT}> .",
                    f"<{ref}> <{UNIT_CORRECTED_AT}> {now.n3()} ."]
    inserted = "\n".join(triple for triple in triples if triple)
    if inserted:
        operations.append(f"INSERT DATA {{ GRAPH <{metadata}> {{ {inserted} }} }}")
    # The metadata graph's edit is the experiment metadata edit, which any
    # other experiment-owned graph among the owners shares.
    with manager._editing_source(METADATA_SOURCE_ID):
        store.update_graphs(" ;\n".join(operations), graph_uris=graphs)

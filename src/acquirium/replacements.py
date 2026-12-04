"""Resolve replacement chains for reads and transform inputs.

Each replacement output claims one input stream. The canonical view
follows those claims forward to the final stage, and the raw view follows
them backward to the base. Readers choose between those two. Internally, a
stored view reads the physical reference itself: a replacement binds the
exact stage it replaces, and a query naming a transform or a stream reads that
stage. Compile the claims before rebinding consumers so they can see the
whole chain.
"""

from acquirium.Storage.values import normalize_value_kind

# The views a reader can ask for. The server and acquirium migrate also
# resolve "stored", which is internal (see the module doc).
VIEWS = ("canonical", "raw")
STORAGE_VIEWS = (*VIEWS, "stored")
# The views a query selects with Query.view: "exact" reads the stage the
# query names, which input_view turns into "stored".
QUERY_VIEWS = (*VIEWS, "exact")


def annotation(instance, key):
    """One entry of the replacement metadata on a plan instance."""
    return (instance.get("annotations") or {}).get(key, {})


def _instances(plan):
    return (plan or {}).get("instances", ())


def input_view(view, *, exact=False):
    """The stage a measurement is read at: one rule for client query reads,
    transform inputs and actor inputs. Returns a storage view.

    By default a measurement reads ``"canonical"``, the chain's final stage,
    however the query found it, even by naming a transform, a stream or a point,
    so a canonical added later reaches every reader. ``.view("raw")`` reads
    the original readings, and ``.view("exact")`` the stage the query
    matched (``"stored"``). ``exact`` inputs always bind the stage they
    name: an upstream transform's ``output(port)``, and the input a replacement
    continues.
    """
    if exact or view == "exact":
        return "stored"
    return view or "canonical"


def input_views(declarations):
    """The view each transform input binds through, keyed by ``(transform, input name)``;
    see ``input_view``.

    An input an output replaces always binds the stream it selects: that is
    how stages are ordered, and following the chain would lead back to the
    transform itself.
    """
    views = {}
    for name, declaration in declarations.items():
        claimed = set(declaration.claimed().values())
        for role, selection in declaration.inputs.items():
            if role in claimed and selection.view is not None:
                raise ValueError(
                    f"transform {name!r} replacement input {role!r} binds the stream it selects; "
                    f"it cannot use view {selection.view!r}"
                )
            view = input_view(selection.view, exact=role in claimed or selection.upstream is not None)
            if views.setdefault((name, role), view) != view:
                raise ValueError(f"transform {name!r} input {role!r} is read through different views")
    return views


def compile(plan, bindings, declarations, views, *, streams, rebind, previous_plan=None, compatible=None):
    """Bind replacement claims, inherit their metadata, and bind following inputs.

    ``streams`` maps each claimed source that is not itself a replacement to
    its unit, quantity kind and value kind. ``compatible(before, after)``
    says whether a replacement may change its input's unit. ``rebind`` moves
    a binding to a different stage and updates its context. Bindings are
    indexed by native instance identity. Returns inherited output metadata.
    """
    instances = plan["instances"]
    outputs = {ref for instance in instances for ref in instance["outputs"].values()}
    removed = {
        op["outputs"][port] for op in _instances(previous_plan)
        for port in annotation(op, "replaces")
    } - outputs
    for instance in instances:
        name = instance["template"]
        for item in bindings[name, instance["key"]]:
            if item["stream"] in removed and views[(name, item["role"])] == "stored":
                raise ValueError(f"transform {name!r} still uses removed output {item['stream']!r}; rebind its input")
    resolved, sources = resolve_claims(instances, bindings, declarations, streams, compatible)
    for instance in instances:
        outputs = instance["outputs"]
        claimed = {port: sources[ref][0] for port, ref in outputs.items() if ref in sources}
        if claimed:
            # Reads report the unit of the stage they resolve to.
            units = {port: resolved[outputs[port]]["unit"] for port in claimed
                     if resolved[outputs[port]]["unit"] is not None}
            instance["annotations"] = {"replaces": claimed, **({"units": units} if units else {})}
    _follow(plan, bindings, views, removed, rebind, {**streams, **resolved})
    return resolved


def resolve_claims(instances, bindings, declarations, streams, compatible):
    """Resolve replacement metadata before selecting dependent transforms or rebinding readers."""
    claims, sources = {}, {}
    for instance in instances:
        name = instance["template"]
        inputs = bindings[name, instance["key"]]
        for port, role in declarations[name].claimed().items():
            refs = {item["stream"] for item in inputs if item["role"] == role}
            if len(refs) != 1:
                raise ValueError(f"transform {name!r} replacement input {role!r} must select exactly one stream per instance")
            source = refs.pop()
            if source in claims:
                raise ValueError(f"stream {source!r} has competing replacements: {claims[source]} and {name}.{port}")
            claims[source] = f"{name}.{port}"
            ref = instance["outputs"][port]
            sources[ref] = (source, declarations[name].outputs[port].unit, name, port)

    resolved = {}

    def inherit(ref, visiting=()):
        """Resolve one stage's metadata from its immediate input, detecting cycles."""
        if ref in resolved:
            return resolved[ref]
        if ref not in sources:
            if ref not in streams:
                raise ValueError(f"replacement input {ref!r} has no registered metadata")
            return streams[ref]
        if ref in visiting:
            raise ValueError(f"replacement cycle at {ref!r}")
        source, unit, name, port = sources[ref]
        base = inherit(source, (*visiting, ref))
        before = str(base["unit"]) if base.get("unit") is not None else None
        after = str(unit) if unit is not None else before
        if before is not None and after != before:
            if compatible is None or not compatible(before, after):
                raise ValueError(
                    f"transform {name!r} replacement {port!r} unit {after!r} is not compatible "
                    f"with its input's unit {before!r}"
                )
        resolved[ref] = {
            "unit": after,
            "quantity_kind": str(base["quantity_kind"]) if base.get("quantity_kind") is not None else None,
            "value_kind": normalize_value_kind(base.get("value_kind")),
        }
        return resolved[ref]

    for ref in sources:
        inherit(ref)
    return resolved, sources


def units(plan):
    """The unit each replacement stage in ``plan`` reports, by stream."""
    result = {}
    for operator in _instances(plan):
        for port, unit in annotation(operator, "units").items():
            result[operator["outputs"][port]] = unit
    return result


def _follow(plan, bindings, views, removed, rebind, metadata):
    """Bind ``canonical`` and ``raw`` inputs through the candidate plan's links.

    A query can match several stages of one identity, such as a source
    property and the replacement attached beside it; each resolves to the
    same stream and binds once. The compiler orders the final bindings.
    """
    refs = {item["stream"] for items in bindings.values() for item in items}
    targets = {view: resolve(plan, refs, view=view) for view in VIEWS}
    for instance in plan["instances"]:
        name, scope = instance["template"], instance["key"]
        own = set(instance["outputs"].values())
        stored, followed = [], {}
        for item in bindings[name, scope]:
            view = views[(name, item["role"])]
            if view == "stored":
                stored.append(item)
                continue
            if item["stream"] in removed:
                # The removed stage's identity continues through its own input.
                continue
            target = targets[view][item["stream"]]
            if target in own and target != item["stream"]:
                raise ValueError(
                    f"transform {name!r} input {item['role']!r} follows its own output {target!r}; "
                    "select it with view='raw' or by its transform"
                )
            bound = item if target == item["stream"] else rebind(item, target, metadata.get(target, {}))
            key = (item["role"], target)
            # Prefer the row that selected this stage, so its context describes it.
            if key not in followed or item["stream"] == target:
                followed[key] = bound
        bindings[name, scope] = [*stored, *followed.values()]


def resolve(plan, refs, *, view="canonical"):
    """Map physical references to the chain head, base, or exact stored stage."""
    if view not in STORAGE_VIEWS:
        raise ValueError("view must be 'canonical' or 'raw'")
    links = {}
    if view != "stored":
        for operator in _instances(plan):
            for port, source in annotation(operator, "replaces").items():
                target = operator["outputs"][port]
                # Each traversal has a single next stage. Reverse the links
                # for raw reads without changing how the chain is walked.
                key, value = (source, target) if view == "canonical" else (target, source)
                if key in links and links[key] != value:
                    raise ValueError(f"conflicting replacement links for {key!r}")
                links[key] = value
    result = {}
    for ref in refs:
        current, visited = ref, set()
        while current in links:
            if current in visited:
                raise ValueError(f"replacement cycle at {current!r}")
            visited.add(current)
            current = links[current]
        result[ref] = current
    return result


def ready_canonical(snapshot, stages, *, plan=None):
    """Fall back from any canonical stage still backfilling to its previous ready stage.

    Walks back through stages whose maintenance reason is ``"backfilling"`` or
    ``"held"`` on a backfilling upstream stage. Current and failed stages (and
    stages held by a failed upstream) are returned unchanged so errors remain
    visible and streams that have finished backfilling serve their cleaned
    values right away.
    """
    replaced = [stage for uri, stage in stages.items() if stage != uri]
    if not replaced:
        return stages
    described = {
        row["stream"]: row["behind"]
        for row in snapshot.describe(list(dict.fromkeys(replaced)))
        if row["behind"] is not None
    }
    if not described:
        return stages
    replaces = {}
    if plan is None:
        plan = snapshot.plan()
    for instance in _instances(plan):
        for port, source in annotation(instance, "replaces").items():
            replaces[instance["outputs"][port]] = source

    def _behind(stream):
        if stream not in described:
            info = snapshot.describe([stream])
            described[stream] = info[0]["behind"] if info else None
        return described[stream]

    def _backfilling(stream):
        seen = set()
        cur = stream
        while cur not in seen:
            seen.add(cur)
            behind = _behind(cur)
            if behind is None:
                return False
            reason = behind.get("reason")
            if reason == "backfilling":
                return True
            if reason == "held" and cur in replaces:
                cur = replaces[cur]
                continue
            return False
        return False

    adjusted = {}
    for uri, stage in stages.items():
        cur = stage
        while cur in replaces and _backfilling(cur):
            cur = replaces[cur]
        adjusted[uri] = cur
    return adjusted

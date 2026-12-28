"""Scope build barriers to a published plan without scheduling extra work.

Each transform has an all-scope generation. Deployment targets use the
same tokens but cover only the scopes touched together. Still-valid groups
are disjoint, so space depends on the current plan, never the reload count.
"""
from collections import Counter, defaultdict
from uuid import uuid4


def adoption(previous, plan, instances):
    """Compare runnable rows, then follow physical output bindings to readers."""
    old = previous.get("plan") or {}
    templates = {row["id"]: row for row in old.get("templates", [])}
    changed, redefined = set(), set()
    for row in plan["templates"]:
        name = row["id"]
        prior = templates.get(name)
        if prior != row:
            changed.add(name)
        if not prior or prior["definition"] != row["definition"]:
            redefined.add(name)

    def bindings(rows):
        """Group the ordered binding rows by consumer."""
        result = defaultdict(list)
        for row in rows:
            result[row["template"], row["instance"]].append(row)
        return result

    before, after = bindings(old.get("bindings", [])), bindings(plan["bindings"])
    prior = previous.get("instances", {})
    removed = prior.keys() - instances.keys()
    changed.update(name for name, _ in removed)
    owners = {ref: key for key, row in instances.items() for ref in row["outputs"].values()}
    readers = defaultdict(set)
    pending = []
    for key, row in instances.items():
        for binding in after.get(key, ()):
            if (owner := owners.get(binding["stream"])) is not None:
                readers[owner].add(key)
        # Match Escapement plan/compare.rs. A declaration location or
        # projected metadata change alone does not replace a calculation.
        previous_row = prior.get(key)
        if previous_row != row:
            changed.add(key[0])
        fields = ("parameters", "outputs", "active_from", "active_until")
        if (key[0] in redefined or previous_row is None
                or any(previous_row.get(f) != row.get(f) for f in fields)
                or before.get(key) != after.get(key)):
            changed.add(key[0])
            pending.append(key)
    # Wait for downstream readers even if their own definitions are unchanged.
    affected = defaultdict(set)
    while pending:
        key = pending.pop()
        name, scope = key
        if scope not in affected[name]:
            affected[name].add(scope)
            pending.extend(readers.get(key, ()))

    # Dropping any member invalidates the entire older target. Never
    # shrink that target to its surviving members, even on A → B → A.
    touched = {name: set(keys) for name, keys in affected.items()}
    for name, key in removed:
        touched.setdefault(name, set()).add(key)
    groups = {(name, token): keys for (name, token), keys in previous.get("groups", {}).items()
              if name not in touched or keys.isdisjoint(touched[name])}
    generations = {}
    for row in plan["templates"]:
        name = row["id"]
        if name in touched or name in redefined:
            generations[name] = uuid4().hex
            if name in affected:
                groups[name, generations[name]] = affected[name]
        else:
            generations[name] = previous["generations"][name]
    return dict(generations=generations, groups=groups, scopes=dict(affected), changed=changed)


def progress(snapshot, state, epoch, generations, *, single=False):
    """Test a fixed source epoch against one pinned snapshot.

    As in snapshot_built, a record reflecting the target or later belongs
    to later work. Check the evaluator cursor first, since before activation
    even a missing record says nothing about the new definition.
    """
    result = dict(target=epoch, epoch=snapshot.epoch, evaluated=snapshot.evaluated)
    for name, expected in generations.items():
        actual = state["generations"].get(name)
        if actual is None:
            return dict(result, state="removed", transform=name)
        # A reload in another scope can leave this group valid.
        valid = actual == expected if single else (name, expected) in state["groups"]
        if not valid:
            return dict(result, state="superseded", transform=name)
    if not generations:
        return dict(result, state="caught_up")
    if snapshot.evaluated < epoch:
        return dict(result, state="evaluating")
    records = snapshot.behind()
    counts = Counter()
    blockers = set()
    for (name, scope), row in records.items():
        if name not in generations or (not single and scope not in state["groups"][name, generations[name]]):
            continue
        if row["reflects"] >= epoch:
            continue
        counts[row["reason"]] += 1
        blockers.add((name, scope))
    # A single-transform wait may be blocked by a failure several stages
    # upstream. Walk only actual holds, never unrelated maintenance.
    seen, stopped = set(), Counter()
    while blockers:
        key = blockers.pop()
        if key in seen:
            continue
        seen.add(key)
        row = records.get(key, {})
        if row.get("reason") in ("paused", "failed"):
            stopped[key[0], row["reason"]] += 1
        blockers.update(map(tuple, row.get("by", ())))
    return dict(result, state="blocked" if stopped else "building" if counts else "caught_up",
                remaining=dict(counts), blockers=[dict(transform=k, reason=r, instances=n)
                                                  for (k, r), n in sorted(stopped.items())])

"""Read retained deployment rows and pass notes without replaying calculations."""

from collections import Counter, defaultdict


def changes(snapshot, name, after, through, scope):
    """Group row beginnings and endings by activation. An edit ends and
    starts a template in one epoch. A gap separates removal and reinstall.
    """
    rows = snapshot.plan_versions(after, template=name, through=through)
    from acquirium.transforms import _digest

    events = defaultdict(Counter)
    examples = defaultdict(dict)
    for table, versions in rows.items():
        for row in versions:
            if scope is not None and table != "templates" and row.get("key", row.get("instance")) != scope:
                continue
            for key in ("since", "until"):
                epoch = row[key]
                if epoch is not None and after < epoch <= through:
                    field = f"{table}_{key}"
                    events[epoch][field] += 1
                    # Show both sides of an edit, but bound the response
                    # even when a single activation changes 30,000 scopes.
                    if field not in examples[epoch]:
                        if table == "templates":
                            example = {"definition_digest": _digest(row["definition"])}
                        else:
                            example = {k: row[k] for k in ("key", "instance", "role", "stream",
                                                           "active_from", "active_until") if k in row}
                        examples[epoch][field] = example
    for epoch, counts in sorted(events.items()):
        begins, ends = counts["templates_since"], counts["templates_until"]
        action = "changed" if begins == ends else ("installed" if begins else "removed")
        yield {"epoch": epoch, "action": action, "rows": dict(counts), "examples": examples[epoch]}


def records(engine, name, kind, after, limit, scope):
    """Page by published epoch, even when no matching records were written."""
    status = engine.status()
    latest, floor = status["published"], status["retention"]
    after = max(0, latest - limit) if after is None else after
    through = min(latest, after + limit)
    result = dict(after=after, through=through, latest=latest, retention=floor,
                  unavailable=[], events=[])
    if after >= through:
        return result
    if kind == "history":
        # Earlier plan rows can survive reading retention. A snapshot before
        # the floor cannot be opened. Keep the requested page boundary
        # even when reading historical rows from that later snapshot.
        snapshot = engine.snapshot()
        result["events"] = list(changes(snapshot, name, after, through, scope))
    else:
        prefix = name + "/"
        for row in engine.epochs(after, through - after):
            note = row["report"]
            if note is None:
                result["unavailable"].append(row["epoch"])
                continue
            if "pass" not in note:
                continue
            matches = [v for k, v in note["instances"].items()
                       if k.startswith(prefix) and (scope is None or k == prefix + scope)]
            if matches:
                result["events"].append(dict(epoch=row["epoch"], committed_ns=row["committed"],
                                             kind=note["pass"], through=note["through"],
                                             statuses=dict(Counter(v["status"] for v in matches)),
                                             evaluated=sum(v["evaluated"] for v in matches)))
    return result

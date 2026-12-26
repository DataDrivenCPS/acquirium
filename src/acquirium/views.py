"""Text views of transform deployment previews and progress, for the CLI.

Each view takes the documents the server returns (``Transforms.preview``,
``apply(dry_run=True)`` and ``inspect``) and returns lines to print, so the
same documents stay available as JSON with ``--json``. Times are UTC and
ranges are half-open: ``2025-01-01 – 2025-02-01`` ends before February.
"""

from __future__ import annotations

import textwrap
from datetime import datetime, timezone

_DAY, _MINUTE, _SECOND = 86_400 * 10**9, 60 * 10**9, 10**9
_LABEL = 21


def when(ns: int | None) -> str:
    """A UTC timestamp as coarsely as it allows: a date at midnight,
    minutes on the minute, and so on down to nanoseconds."""
    if ns is None:
        return "unbounded"
    moment = datetime.fromtimestamp(ns // 10**9, tz=timezone.utc)
    if ns % _DAY == 0:
        return moment.strftime("%Y-%m-%d")
    if ns % _MINUTE == 0:
        return moment.strftime("%Y-%m-%d %H:%M")
    if ns % _SECOND == 0:
        return moment.strftime("%Y-%m-%d %H:%M:%S")
    return moment.strftime("%Y-%m-%d %H:%M:%S") + f".{ns % 10**9:09d}"


def span(start: int | None, end: int | None) -> str:
    return f"{when(start)} – {when(end)}"


def _line(label, text=""):
    """``label`` and ``text`` in two columns; a long label pushes its text
    along rather than running into it."""
    return f"  {label.ljust(_LABEL - 1)} {text}".rstrip()


def _lines(label, items):
    """``label`` beside the first item and the rest aligned under it."""
    items = list(items) or ["None"]
    return [_line(label if i == 0 else "", item) for i, item in enumerate(items)]


def _name(transform, scope):
    return transform if scope == transform else f"{transform} / {scope}"


def _window(spec):
    """A declaration's window, as a user wrote it."""
    if spec is None:
        return "none"
    kind = spec["kind"]
    if kind == "pointwise":
        return "Pointwise()"
    if kind == "fixed":
        return f"FixedBucket({_duration(spec['width_ns'])})"
    text = f"Rolling(lookback={_duration(spec['lookback_ns'])}, step={_duration(spec['step_ns'])}"
    if spec.get("lookahead_ns"):
        text += f", lookahead={_duration(spec['lookahead_ns'])}"
    return text + ")"


def _duration(ns):
    for unit, size in (("d", _DAY), ("h", 3600 * _SECOND), ("m", _MINUTE), ("s", _SECOND), ("ms", 10**6), ("us", 1000)):
        if ns and ns % size == 0:
            return f"{ns // size}{unit}"
    return f"{ns}ns"


def _value(value):
    return "unset" if value is None else repr(value) if isinstance(value, str) else str(value)


def deployment_preview(transforms: list[dict], verbose: bool = False, *, empty=True) -> list[str]:
    """The deployment preview: a count of every instance the reports
    cover by how the activation changes it, then the shared impact layout
    (``_impact``), with each changed transform's reasons.

    ``transforms`` are preview reports, as ``reload --dry-run`` returns them.
    ``verbose`` adds each instance, its reasons and every range.
    """
    counts = {}
    for report in transforms:
        for item in report["instances"]:
            work = item.get("work")
            if work is None:
                key = "waiting"
            elif work["change"] != "unchanged":
                key = work["change"]
            else:
                key = "potentially affected downstream" if work["may_change"] else "unchanged"
            counts[key] = counts.get(key, 0) + 1
    rows = _deployment_rows(transforms)
    if not any(row["kind"] or row["may_change"] for row in rows):
        return ["Nothing would change."] if empty else []
    order = ("new", "redefined", "rebound", "removed", "potentially affected downstream", "waiting", "unchanged")
    lines = ["Deployment preview", "  " + " · ".join(f"{counts[key]} {key}" for key in order if counts.get(key))]
    reports = {report["name"]: report for report in transforms}
    explained = set()

    def reasons(name, found):
        """A transform's reasons, once each: a reason of one instance with
        its details, a reason of several with how many have it."""
        report, lines, seen = reports[name], [], {}
        for row in found:
            for reason in row["reasons"]:
                seen.setdefault(reason, []).append(row["item"])
        for reason, items in seen.items():
            if len(items) == 1 or reason in ("function_changed", "window_changed"):
                pairs = _reason(reason, report, items[0], items[0].get("changes", {}), explained)
            else:
                pairs = [(_REASON_LABEL.get(reason, reason), f"in {len(items)} instances")]
            # In the value column, under the transform's counts.
            lines += [_line("", f"{label}: {text}" if label and text else label or f"  {text}")
                      for label, text in pairs]
        return lines

    def detail(row):
        report, item = reports[row["transform"]], row["item"]
        found = []
        for reason in row["reasons"]:
            found += [_line(label, text) for label, text in
                      _reason(reason, report, item, item.get("changes", {}), set())]
        return found

    return lines + [""] + _impact(rows, verbose, reasons=reasons, detail=detail)


def _deployment_rows(transforms):
    """Impact rows (``_impact``) from deployment preview reports: one per
    instance with preview work."""
    rows = []
    for report in transforms:
        for item in report["instances"]:
            work = item.get("work")
            if work is None:
                continue
            change = work["change"]
            rows.append({
                "transform": report["name"], "scope": item["scope"],
                "kind": None if change == "unchanged" else change,
                "reasons": work["reasons"], "calculate": work["calculate"], "pending": [],
                "retract": work["retract"], "windows": work["windows"], "pending_windows": 0,
                "input_rows": work["input_rows"], "output_rows": work["output_rows"],
                "potential": work.get("potential") or _NO_POTENTIAL,
                "sequential": work.get("sequential", False), "earliest": work.get("earliest"),
                "may_change": work["may_change"], "via": work["affected_by"],
                "outputs": item.get("outputs", {}), "within_limits": work["within_limits"],
                "skipped": None, "item": item,
            })
    return rows


def _spans(ranges) -> list[str]:
    return [span(start, end) for start, end in ranges]


def recompute_preview(preview: dict, verbose: bool = False) -> list[str]:
    """The recomputation preview (``preview_recompute``): the ranges asked
    for, then the shared impact layout (``_impact``): the windows evaluated
    again, directly, and what the readers downstream may evaluate where
    the results change. ``verbose`` adds each scope's effective ranges and
    every range."""
    ranges = preview["ranges"]
    lines = [f"Recompute {preview['transform']}",
             _line("Ranges", "all history" if ranges is None else "; ".join(_spans(ranges))),
             ""]

    def detail(row):
        if row["kind"] != "recompute":
            return []
        found = _lines("Effective", _spans(row["item"]["effective"]))
        if row["pending_windows"]:
            found.append(_line("Pending", f"{row['pending_windows']:,} window(s) already due, "
                                          "evaluated once for every request"))
        return found

    return lines + _impact(_recompute_rows(preview), verbose, detail=detail)


def _recompute_rows(preview):
    """Impact rows (``_impact``) from a recomputation preview: the scopes
    named, then each reader downstream."""
    rows = []
    for row in preview["instances"]:
        rows.append({
            "transform": preview["transform"], "scope": row["scope"],
            "kind": None if row["skipped"] else "recompute", "reasons": [],
            "calculate": row["reevaluated"], "pending": row["pending"], "retract": [],
            "windows": row["windows"], "pending_windows": row["pending_windows"],
            "input_rows": row["input_rows"], "output_rows": row["output_rows"],
            "potential": row.get("potential") or _NO_POTENTIAL, "sequential": row["sequential"],
            "earliest": row.get("earliest"), "may_change": False, "via": [],
            "outputs": row.get("outputs", {}), "within_limits": row["within_limits"],
            "skipped": row["skipped"], "item": row,
        })
    for row in preview.get("downstream", ()):
        rows.append({
            "transform": row["transform"], "scope": row["scope"], "kind": None, "reasons": [],
            "calculate": [], "pending": [], "retract": [], "windows": 0, "pending_windows": 0,
            "input_rows": 0, "output_rows": 0, "potential": row["potential"],
            "sequential": row["sequential"], "earliest": row["earliest"], "may_change": True,
            "via": row["via"], "outputs": row.get("outputs", {}), "within_limits": True,
            "skipped": None, "item": row,
        })
    return rows


# The impact layout every preview shares: deployment, stream deletion and
# recomputation. Each turns its document into one row per instance (see
# ``_deployment_rows``) and keeps its own header, reasons and confirmation.
#
#   Summary         totals: direct, retracted, potential, earliest
#   Direct          per transform: what the operation schedules itself
#   Potential       per transform: what readers may do if what they read
#                   changes, which may be nothing
#   Instances       --verbose only: each instance and every range
#   Warnings        sequential carries, uncertain counts, limits, skips
#
# Escapement keeps an instance's direct and potential ranges disjoint and
# merges every path that reaches it, so the totals are plain sums.

_NO_POTENTIAL = {"anchors": [], "windows": 0, "input_rows": 0, "uncertain": False}

_REASON_LABEL = {"function_changed": "Function changed", "window_changed": "Window changed",
                 "roles_changed": "Inputs changed", "parameters_changed": "Parameters changed",
                 "outputs_changed": "Outputs changed", "bindings_changed": "Bindings changed",
                 "activity_changed": "Activity bounds changed"}


def _plural(n, word):
    return f"{n:,} {word}" + ("" if n == 1 else "s")


def _potential(row):
    """Whether ``row`` shows potential work: readers it may evaluate, or a
    count it cannot make."""
    p = row["potential"]
    return bool(p["anchors"] or p["windows"] or p["uncertain"]) or (row["kind"] is None and row["may_change"])


def _impact(rows, verbose, *, reasons=None, detail=None) -> list[str]:
    """The shared impact layout over impact rows: the summary, the direct
    and potential work per transform, each instance under ``verbose``, and
    the warnings. ``reasons(transform, rows)`` gives a changed transform's
    reasons and ``detail(row)`` an instance's own lines."""
    direct = [row for row in rows if row["kind"]]
    potential = [row for row in rows if _potential(row)]
    lines = ["Summary"]
    if direct:
        lines.append(_line("Direct", _totals(direct, "windows", "input_rows")))
    retracted = [row for row in direct if row["retract"]]
    if retracted:
        ranges = sum(len(row["retract"]) for row in retracted)
        output = sum(row["output_rows"] for row in retracted)
        lines.append(_line("Retract", f"{_plural(ranges, 'range')} in {_plural(len(retracted), 'instance')}, "
                                      f"{_plural(output, 'stored output row')}"))
    if potential:
        lines.append(_line("Potential", _totals(potential, None, None)))
    earliest = [row["earliest"] for row in rows if row["earliest"] is not None]
    if earliest:
        lines.append(_line("Earliest", when(min(earliest))))
    if direct:
        lines += ["", "Direct"]
        for name, found in _by_transform(direct):
            lines += _direct_transform(name, found)
            if reasons is not None:
                lines += reasons(name, found)
    if potential:
        lines += ["", "Potential downstream work: only where what it reads changes"]
        for name, found in _by_transform(potential):
            lines += _potential_transform(name, found)
    if verbose:
        lines += ["", "Instances"]
        for row in rows:
            if row["kind"] or _potential(row) or row["skipped"]:
                lines += _instance(row, detail)
    warnings = _warnings(rows)
    if warnings:
        lines += ["", "Warnings"]
        for warning in warnings:
            lines += textwrap.wrap(warning, width=100, initial_indent="  ", subsequent_indent="    ")
    return lines


def _totals(rows, windows, input_rows):
    """``N transforms, M instances: ≤ W windows, ≤ R input rows``, from the
    direct counts, or the potential ones when ``windows`` is ``None``."""
    transforms = len({row["transform"] for row in rows})
    if windows is None:
        w = sum(row["potential"]["windows"] for row in rows)
        r = sum(row["potential"]["input_rows"] for row in rows)
    else:
        w = sum(row[windows] + row["pending_windows"] for row in rows)
        r = sum(row[input_rows] for row in rows)
    counted = f"≤ {_plural(w, 'window')}, ≤ {_plural(r, 'input row')}" if w or r else "no windows to calculate"
    return f"{_plural(transforms, 'transform')}, {_plural(len(rows), 'instance')}: {counted}"


def _by_transform(rows):
    found = {}
    for row in rows:
        found.setdefault(row["transform"], []).append(row)
    return sorted(found.items())


def _direct_transform(name, rows):
    """A transform's direct work, in two lines: what changes and at most
    how much, then the ranges, the earliest of them and the streams."""
    kinds = {}
    for row in rows:
        kinds[row["kind"]] = kinds.get(row["kind"], 0) + 1
    kinds = {{"recompute": "recomputed"}.get(k, k): n for k, n in kinds.items()}
    if len(kinds) == 1:
        kind = next(iter(kinds))
        parts = [kind if len(rows) == 1 else f"{_plural(len(rows), 'instance')}, {kind}"]
    else:
        parts = [f"{_plural(len(rows), 'instance')}: " + ", ".join(f"{n} {k}" for k, n in kinds.items())]
    windows = sum(row["windows"] + row["pending_windows"] for row in rows)
    calculate = sum(len(row["calculate"]) + len(row["pending"]) for row in rows)
    if calculate or windows:
        parts += [f"≤ {_plural(windows, 'window')}",
                  f"≤ {_plural(sum(row['input_rows'] for row in rows), 'input row')}"]
    lines = [_line(name, " · ".join(parts))]
    ranges = []
    if calculate:
        first = min(r[0] for row in rows for r in row["calculate"] + row["pending"])
        replaced = sum(row["output_rows"] for row in rows if not row["retract"])
        text = f"calculates {_plural(calculate, 'range')} from {when(first)}"
        ranges.append(text + (f", replacing ≤ {_plural(replaced, 'stored row')}" if replaced else ""))
    pending = sum(row["pending_windows"] for row in rows)
    if pending:
        ranges.append(f"{_plural(pending, 'window')} already due, evaluated once for every request")
    retract = sum(len(row["retract"]) for row in rows)
    if retract:
        first = min(r[0] for row in rows for r in row["retract"])
        output = sum(row["output_rows"] for row in rows if row["retract"])
        ranges.append(f"retracts {_plural(retract, 'range')} from {when(first)} "
                      f"({_plural(output, 'stored row')})")
    if ranges:
        lines.append(_line("", "; ".join(ranges)))
    streams = {stream for row in rows for stream in row["outputs"].values()}
    if streams:
        ports = sorted({port for row in rows for port in row["outputs"]})
        lines.append(_line("", f"{_plural(len(streams), 'output stream')} ({_few(ports)})"))
    return lines


def _potential_transform(name, rows):
    """A transform's potential work: through what, at most how much, and
    from when."""
    via = sorted({cause["transform"] for row in rows for cause in row["via"]} - {name})
    p = [row["potential"] for row in rows]
    parts = [_plural(len(rows), "instance")]
    if via:
        parts[0] += " via " + _few(via)
    parts.append(f"≤ {_plural(sum(x['windows'] for x in p), 'window')}")
    if any(row["kind"] for row in rows):
        parts.append("beyond its direct work")
    lines = [_line(name, " · ".join(parts))]
    ranges = sum(len(x["anchors"]) for x in p)
    if ranges:
        first = min(r[0] for x in p for r in x["anchors"])
        lines.append(_line("", f"{_plural(ranges, 'range')} from {when(first)}"))
    return lines


def _few(names, shown=3):
    """Up to ``shown`` names, then how many more."""
    names = list(names)
    text = ", ".join(names[:shown])
    return text + (f" (+{len(names) - shown} more)" if len(names) > shown else "")


def _instance(row, detail):
    """One instance under ``--verbose``: its operation's own lines, then
    every direct and potential range, its streams and what it reads."""
    kind = {"recompute": "recomputed"}.get(row["kind"], row["kind"]) or (
        "skipped" if row["skipped"] else "potential")
    lines = [f"  {_name(row['transform'], row['scope'])}  ({kind})"]
    body = list(detail(row)) if detail is not None else []
    if row["skipped"]:
        body.append(_line("Skipped", row["skipped"]))
    if row["retract"]:
        body += _lines("Retract", _spans(row["retract"]))
    if row["kind"] and row["kind"] != "removed" and (row["calculate"] or row["pending"] or not row["retract"]):
        body += _lines("Calculate", _spans(row["calculate"]))
        if row["pending"]:
            body += _lines("Already due", _spans(row["pending"]))
        body.append(_line("Windows", f"≤ {row['windows'] + row['pending_windows']:,}"))
        body.append(_line("Input rows", f"≤ {row['input_rows']:,}"))
    if row["kind"]:
        body.append(_line("Existing output rows", f"{row['output_rows']:,}"))
    p = row["potential"]
    if _potential(row):
        body += _lines("May calculate", _spans(p["anchors"]))
        body.append(_line("Potential windows", f"≤ {p['windows']:,}, reading ≤ {p['input_rows']:,} row(s)"))
    if row["via"]:
        body.append(_line("Depends on", ", ".join(_name(c["transform"], c["scope"]) for c in row["via"])))
    if row["outputs"]:
        body += _lines("Outputs", [f"{port} → {stream}" for port, stream in sorted(row["outputs"].items())])
    if row["earliest"] is not None:
        body.append(_line("Earliest", when(row["earliest"])))
    return lines + ["  " + line for line in body]


def _warnings(rows):
    """What the counts cannot say, per transform: a sequential carry with
    no known end, windows no extent shows, and limits and skips."""
    found = []
    for name, group in _by_transform(rows):
        reached = [row for row in group if row["kind"] or _potential(row)]
        carry = [row for row in reached if row["sequential"]]
        if carry:
            first = [row["earliest"] for row in carry if row["earliest"] is not None]
            start = f" from {when(min(first))}" if first else ""
            found.append(f"{name} reads its own output: once a result changes{start}, it carries on past "
                         "the ranges shown until results stop changing. Where it stops is not known "
                         "in advance.")
        if any(row["potential"]["uncertain"] for row in group):
            found.append(f"{name}: an input may get output where none is stored now, so it may evaluate "
                         "windows these counts do not include.")
        if any(not row["within_limits"] for row in group):
            found.append(f"{name}: exceeds one pass's limits; it builds over several passes.")
        for row in group:
            if row["skipped"]:
                found.append(f"{_name(name, row['scope'])} is skipped: {row['skipped']}.")
    return found


def _reason(reason, report, item, changes, explained):
    """One reason an instance changes, as ``(label, text)`` pairs: what
    changed, and from what to what. ``explained`` holds the transforms
    whose code changes are already listed, so a transform with many
    scopes lists them once."""
    fields = report.get("fields", {})
    if reason == "function_changed":
        code = report.get("code") or {}
        if report["name"] in explained:
            return [("Function changed", "(as above)")]
        explained.add(report["name"])
        details = list(code.get("changed", []))
        details += [f"{dist} {_value(old)} → {_value(new)}" for dist, (old, new) in code.get("distributions", {}).items()]
        details += [f"Python runtime ({part})" for part in code.get("runtime", [])]
        pairs = [("Function changed" if i == 0 else "", d) for i, d in enumerate(details or [""])]
        pairs += [("Tracked whole" if i == 0 else "", w) for i, w in enumerate(code.get("widened", ()))]
        return pairs
    if reason == "window_changed" and "window" in fields:
        old, new = fields["window"]
        return [("Window", f"{_window(old)} → {_window(new)}")]
    if reason == "parameters_changed":
        return [(key, f"{_value(old)} → {_value(new)}")
                for key, (old, new) in changes.get("parameters", {}).items()] or [("Parameters changed", "")]
    if reason == "activity_changed":
        return [(key, f"{when(old)} → {when(new)}")
                for key in ("active_from", "active_until") if key in changes
                for old, new in [changes[key]]]
    if reason == "bindings_changed":
        found = [change for change in report.get("changes", [])
                 if change["scope"] == item["scope"] and change["change"] in ("binding", "stage")]
        return [(change["input"], f"{', '.join(change['before']) or 'nothing'} → "
                                  f"{', '.join(change['after']) or 'nothing'}") for change in found] \
            or [("Bindings changed", "")]
    return [(_REASON_LABEL.get(reason, reason), "")]


def declaration_conflicts(conflicts: list[dict], *, accepted: bool = False) -> list[str]:
    """Each declaration conflict with its installed and proposed locations,
    then how to accept them, or, once ``accepted``, that they were."""
    if not conflicts:
        return []
    lines = ["Declaration conflicts"]
    for item in conflicts:
        lines += ["", f"  {item['kind'].capitalize():<12} {item['name']}",
                  f"  {'Installed':<12} {item['installed'] or '(not recorded: installed before locations were kept)'}",
                  f"  {'Proposed':<12} {item['proposed']}"]
    if accepted:
        lines += ["", "Replaced as acknowledged with --allow-replacement."]
    else:
        lines += ["", "To accept these replacements, run:", "  acquirium reload --allow-replacement"]
    return lines


_STAGES = {
    "rejected": "Nothing was changed.",
    "failed": "Changes had begun when it stopped.",
}


def deployment_error(report: dict, *, startup: bool = False) -> list[str]:
    """A reload error (``deployment.DeploymentError.report``): what failed,
    the declaration at fault with its entry, line and remedy, what had
    changed, and what is installed and running now. ``startup`` words it
    for the configuration a server installs as it starts."""
    stage = report.get("stage", "failed")
    if startup:
        lines = ["The server started without installing its configuration. "
                 + ("Its previously installed transforms were recovered." if stage == "rejected"
                    else "Changes had begun when it stopped.")]
    else:
        lines = [f"Reload {'rejected' if stage == 'rejected' else 'failed'}. {_STAGES.get(stage, '')}".rstrip()]
    if report.get("conflicts"):
        lines += [""] + declaration_conflicts(report["conflicts"])
    else:
        lines += ["", report.get("message", "")]
    declaration = report.get("declaration") or {}
    if declaration:
        lines.append("")
        lines.append(_line(f"{str(declaration.get('kind') or 'entry').capitalize()}",
                           declaration.get("name") or "(name unknown)"))
        for label, key in (("Entry", "location"), ("Config", "config")):
            if declaration.get(key):
                lines.append(_line(f"{label}", declaration[key]))
        if declaration.get("line") is not None:
            code = f": {declaration['code']}" if declaration.get("code") else ""
            lines.append(_line("Line", f"{declaration.get('file') or ''}:{declaration['line']}{code}"))
        for label, key in (("Input", "input"), ("Scope", "scope"), ("Error", "error"),
                           ("Expected", "expected"), ("Remedy", "remedy")):
            if declaration.get(key):
                lines.append(_line(f"{label}", declaration[key]))
    if report.get("changes"):
        lines += ["", "Changed before it stopped"] + [f"  - {change}" for change in report["changes"]]
    if report.get("deployment"):
        lines += [""] + deployment_state(report["deployment"])
    return lines


def deployment_state(state: dict) -> list[str]:
    """The installed transforms and the running and stopped actors."""
    transforms = ", ".join(state.get("transforms", ())) or "none"
    if state.get("pending"):
        transforms += " (a newer plan awaits publication)"
    actors = state.get("actors", {})
    lines = ["Installed now", _line("Transforms", transforms),
             _line("Actors running", ", ".join(actors.get("running", ())) or "none")]
    if actors.get("stopped"):
        lines.append(_line("Actors stopped", ", ".join(actors["stopped"])
                           + " (checkpoints and timers kept)"))
    return lines


def recompute_status(status: dict) -> list[str]:
    """A recomputation's progress (``recompute-status``)."""
    lines = [f"Recomputation {status['request_id']}: {status['state']}"]
    for row in status["instances"]:
        counts = row.get("windows") or {}
        # The count evaluated is exact and final once nothing is left; what
        # is left is an upper bound from where the readings are now.
        done = f"{row['state']}, {counts.get('evaluated', 0):,} window(s) evaluated"
        if row["remaining"] and row["state"] != "complete":
            left = counts.get("remaining")
            done += f", at most {left:,} left" if left is not None else ", more left"
        lines.append(_line(_name(row["transform"], row["scope"]), done))
        if row["remaining"] and row["state"] != "complete":
            lines += _lines("  Remaining", _spans(row["remaining"]))
        if row["superseded"]:
            lines += _lines("  Superseded", _spans(row["superseded"]))
        if row.get("reason"):
            lines.append(_line("  Why", row["reason"]))
        if row.get("error"):
            lines.append(_line("  Failed", f"{row['error']['kind']}: {row['error']['message']}"))
        if row.get("held_by"):
            lines += _lines("  Held by", [_name(h["transform"], h["scope"]) for h in row["held_by"]])
    if status["state"] == "failed":
        lines += ["", "Failures hold the rest: fix their cause, then retry them (Acquirium.retry_engine), "
                      "which resumes it."]
    return lines


def deletion_preview(preview: dict, verbose: bool = False) -> list[str]:
    """The stream deletion preview (``preview_stream_deletion``): the stream
    and its readings, what leaves the graph and what stays, the replacement
    stages and drivers involved, then the transform impact in the layout of
    ``deployment_preview``, with each instance under ``verbose``."""
    stream, readings, graph = preview["stream"], preview["readings"], preview["graph"]
    name = f"{stream['source_id']}/{stream['stream_name']}"
    engine = (f"engine stream {stream['engine_id']}" if stream["engine_id"] is not None
              else "never written")
    lines = [f"Delete stream {name}", _line("Stream", f"{stream['stream_uri']}  ({engine})")]
    if readings["row_count"]:
        lines.append(_line("Readings", f"{readings['row_count']:,} from {readings['earliest']} "
                                       f"to {readings['latest']}"))
    else:
        lines.append(_line("Readings", "none"))
    if not stream["registered"]:
        lines.append(_line("Registration", "already gone from the graph"))
    deletion = preview.get("deletion")
    if deletion is not None:
        status = deletion["status"].capitalize()
        detail = f": {deletion['error']}" if deletion.get("error") else ""
        lines.append(_line("Status", f"{status}{detail}; deleting again resumes it"))
    lines.append(_line("Graph", f"removes {len(graph['remove'])} triple(s): the registration and its links"))
    for point in graph["points"]:
        if point["removed"]:
            lines.append(_line("  Removes", f"{point['uri']} (its generated point)"))
            continue
        keeps = []
        if not point["generated"]:
            keeps.append("plant property")
        if point["shared_with"]:
            keeps.append(f"{len(point['shared_with'])} other stream(s)")
        if point["referenced_by"]:
            keeps.append(f"referenced by {len(point['referenced_by'])} node(s)")
        lines.append(_line("  Keeps", f"{point['uri']} ({', '.join(keeps)})"))
    if preview["canonical"]:
        chain = " → ".join(f"{stage['transform']}.{stage['port']}" for stage in preview["canonical"])
        lines.append(_line("Replacements", f"raw stream → {chain}; only the raw stream is deleted"))
    drivers = preview["drivers"]
    if drivers:
        lines.append(_line("Drivers", ", ".join(driver["name"] for driver in drivers)
                           + " report this source and will skip the stream"))
    lines += ["", "Transform impact"]
    impact = deployment_preview(preview["transforms"], verbose) if preview["transforms"] \
        else ["Nothing would change."]
    lines += ["  " + line if line else line for line in impact]
    lines += ["", preview["notice"]]
    return lines


def deleted_streams(records: list[dict]) -> list[str]:
    """``stream list --deleted``: each deletion's status, stream, time,
    drivers and error."""
    if not records:
        return ["No deleted streams."]
    lines = []
    for record in records:
        when_text = record["deleted_at"] or record["requested_at"]
        drivers = ", ".join(driver["name"] for driver in record.get("drivers", ())) or "-"
        lines.append(f"{record['status'].capitalize():<9} {record['source_id']}/{record['stream_name']}  "
                     f"{when_text}  drivers={drivers}  request={record['request_id']}")
        if record.get("error"):
            lines.append(f"          error: {record['error']}")
    return lines


def driver_inspection(driver: dict) -> list[str]:
    """``driver inspect``: a running driver, its sources, each stream whose
    corrected unit its declaration contradicts, and each deleted stream it
    skips, with how to resume it."""
    counts = driver.get("streams") or {}
    lines = [f"{driver['name']}  {driver['status']}",
             _line("Spec", driver["spec"]),
             _line("Started", driver["started_at"]),
             _line("Sources", ", ".join(driver.get("sources", ())) or "-")]
    for key, value in sorted((driver.get("activity") or {}).items()):
        lines.append(_line(key.replace("_", " ").capitalize(), value))
    if counts:
        lines.append(_line("Streams", f"{counts['active']} active of {counts['total']} declared"))
    conflicts = driver.get("unit_conflicts") or []
    if conflicts:
        lines += ["", "Corrected units kept (readings still collected)"]
        for stream in conflicts:
            lines.append(f"  {stream['source_id']}/{stream['stream_name']}")
            lines.append(_line("  Driver supplies", f"<{stream['supplied']}>" if stream["supplied"] else "no unit"))
            lines.append(_line("  Server keeps", f"<{stream['retained']}>" if stream["retained"] else "no unit"))
        lines += ["  Update the driver's declaration to match, or correct the unit again with "
                  "Acquirium.correct_unit.", ""]
    suspended = driver.get("suspended") or []
    if not suspended:
        lines.append(_line("Suspended", "none"))
        return lines
    lines += ["", "Suspended streams"]
    for stream in suspended:
        lines.append(f"  {stream['source_id']}/{stream['stream_name']}")
        lines.append(_line("  Reason", f"{stream['reason']} on the server (deletion {stream['request_id']})"))
        lines.append(_line("  Since", stream["since"]))
        lines.append(_line("  Skipped", f"{stream['skipped']:,} reading(s), not replayed"))
    lines += ["", "To report a stream again: acquirium stream undelete STREAM --source SOURCE",
              "It starts empty; skipped readings stay missing."]
    return lines


_STATUS = {"active": "Current", "activating": "Activating", "backfilling": "Backfilling",
           "stale": "Waiting", "held": "Held", "failed": "Failed", "pending": "Activating",
           "waiting": "Unmatched", "ambiguous": "Unmatched", "paused": "Paused"}
_CURRENT = float("inf")


class Progress:
    """When this viewer last saw each instance's frontier advance.

    Escapement records the first unbuilt anchor of an instance that is
    behind, but not when it last moved, so the viewer compares successive
    snapshots itself. The first sight of an instance is a baseline with no
    progress to report. A later snapshot whose frontier is further on, or
    that finds the instance current, records the moment. A new version of
    the instance, or a frontier that moves back (a correction or a
    redefinition reopened earlier windows), starts a new baseline. Nothing
    is stored outside the viewer.
    """

    def __init__(self):
        self._seen = {}

    def observe(self, key, version, position, now):
        """Record ``position`` for instance ``key`` at ``now`` (seconds,
        any monotonic clock) and return when it last advanced, or None."""
        seen = self._seen.get(key)
        if seen is None or seen[0] != version or position < seen[1]:
            self._seen[key] = (version, position, None)
            return None
        advanced = now if position > seen[1] else seen[2]
        self._seen[key] = (version, position, advanced)
        return advanced


def _position(failure):
    """An instance's place in its build: its frontier while behind, with
    nothing built first, and past every frontier once current."""
    if failure is None:
        return _CURRENT
    frontier = failure.get("frontier")
    return float("-inf") if frontier is None else frontier


def summary_table(transforms):
    """One line per installation, including scopes without runnable bindings."""
    states = ["active", "activating", "backfilling", "held", "failed", "paused", "waiting", "ambiguous", "pending"]
    rows = [["Transform", "Instances", "Current", "Activating", "Building", "Held", "Failed",
             "Paused", "Unmatched", "Ambiguous", "Pending"]]
    for item in transforms:
        counts = item["instance_statuses"]
        rows.append([item["name"], f"{item['instances']:,}", *(f"{counts.get(k, 0):,}" for k in states)])
    widths = [max(map(len, column)) for column in zip(*rows)]
    lines = ["  ".join(cell.rjust(width) if i else cell.ljust(width)
                       for i, (cell, width) in enumerate(zip(row, widths))) for row in rows]
    for item in transforms:
        if pause := item.get("paused"):
            lines.append(f"{item['name']}  {pause['state']}  {pause['state'].title()} since epoch {pause['since']}")
        if upstream := item.get("paused_upstream"):
            lines.append(f"{item['name']}  Waiting on paused: {', '.join(upstream)}")
        if item.get("error"):
            lines.append(f"{item['name']} — {item['error']}")
    return lines


def transform_status(transforms: list[dict], progress: Progress, now: float, *,
                     interval: float = 2.0, bounds: bool = False) -> list[str]:
    """One frame of ``acquirium transform list --watch``, or of ``inspect
    --watch`` with ``bounds`` to show each instance's activity bounds.

    ``transforms`` are inspection documents read at one snapshot. Each
    instance shows its status, the first window not yet built when it is
    behind, and how long ago this viewer saw it advance. Failures and the
    instances holding others back follow the table.
    """
    if transforms and "instance_statuses" in transforms[0]:
        return [f"Acquirium — Transform status    Refreshing every {interval:g}s", "",
                *summary_table(transforms), "", "Ctrl+C to exit"]
    rows, notes, counts = [], [], {}
    for transform in transforms:
        pause = transform.get("paused")
        if pause:
            notes.append(f"  {transform['name']} is {pause['state']} since epoch {pause['since']}: "
                         "nothing of it is evaluated until it is resumed")
        for item in transform["instances"]:
            scope = item["scope"]
            status = _STATUS.get(item["status"], item["status"].title())
            if pause and item["status"] not in ("failed", "waiting", "ambiguous"):
                # Current or behind, it is evaluated no further while paused.
                status = "Paused"
            failure = item.get("failure")
            key = (transform["name"], scope)
            moved = None
            if "id" in item:
                moved = progress.observe(key, item.get("version"), _position(failure), now)
            frontier = failure.get("frontier") if failure else None
            next_window = when(frontier) if failure and frontier is not None else "—"
            row = [transform["name"], "" if scope == transform["name"] else scope, status, next_window,
                   "—" if moved is None else f"{now - moved:.0f}s ago"]
            if bounds:
                row.insert(3, span(item.get("active_from"), item.get("active_until"))
                           if "active_from" in item or "active_until" in item else "all")
            rows.append(row)
            counts[status] = counts.get(status, 0) + 1
            name = _name(transform["name"], scope)
            if failure and failure.get("reason") == "held":
                upstream = set(item.get("paused_upstream", ()))
                held = ", ".join(_name(*by) + (" (paused)" if by[0] in upstream else "")
                                 for by in failure.get("by", []))
                notes.append(f"  {name} waits on {held}")
            if failure and "message" in failure:
                windows = ", ".join(span(*w) for w in failure.get("windows", []))
                notes.append(f"  {name} failed{f' at {windows}' if windows else ''}: {failure['message']}")
        if transform.get("error") and not any("message" in (i.get("failure") or {}) for i in transform["instances"]):
            notes.append(f"  {transform['name']}: {transform['error']}")
    header = ["Transform", "Scope", "Status", "Next window", "Progress"]
    if bounds:
        header.insert(3, "Active")
    widths = [max(len(str(row[i])) for row in [header, *rows]) for i in range(len(header))]
    table = ["  ".join(str(cell).ljust(width) for cell, width in zip(row, widths)).rstrip()
             for row in [header, *rows]]
    order = ("Current", "Activating", "Backfilling", "Waiting", "Held", "Paused", "Failed", "Unmatched")
    summary = " · ".join(f"{counts[status]} {status.lower()}" for status in order if counts.get(status))
    title = "Acquirium — Transform status"
    lines = [f"{title}{f'Refreshing every {interval:g}s':>{max(len(table[0]) - len(title), 24)}}", "", *table]
    if not rows:
        lines.append("No transforms installed.")
    lines += ["", summary] if summary else []
    lines += ["", *notes] if notes else []
    return lines + ["", "Ctrl+C to exit"]

"""Collect and present diagnostics for `acquirium doctor`.

``collect`` reads one operational sample with environment facts. A
named target adds one explicit read. Missing facts remain unknown.

``doctor`` renders that document as text and ``report`` as Markdown for a
bug report. A report selects its fields explicitly and scrubs free text
(``scrub``): credentials, connection strings and numbers that may be
measurements are removed, and only the first line of an error is kept.
Everything is generated locally; nothing is sent anywhere.
"""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import re
from typing import Any

import requests

from acquirium.Client.client import get_json
from acquirium.operations import health, issue_lines, validated
from acquirium.internals.versions import environment, package_version

def _call(read, missing):
    """Read the requested target without discarding the server sample on failure."""
    try:
        return read(), None
    except requests.HTTPError as error:
        status = error.response.status_code if error.response is not None else None
        if status == 404:
            return None, missing
        return None, f"HTTP {status}: {_first_line(getattr(error, 'detail', None) or error)}"
    except requests.RequestException as error:
        return None, f"could not connect: {type(error).__name__}"
    except (KeyError, TypeError, ValueError) as error:
        return None, f"unreadable response: {error}"


def collect(client, *, transform: str | None = None, driver: str | None = None) -> dict[str, Any]:
    """The diagnostics document for ``client``'s server, with an optional target.

    ``client`` is an ``AcquiriumClient``. When the server cannot be reached,
    ``server`` is ``{"reachable": False, "error": ...}`` and the client
    section is still complete. ``target`` holds the named transform's or
    driver's inspection, or ``{"error": ...}`` when it is unknown.
    """
    document: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "client": {"acquirium": package_version("acquirium"),
                   "escapement": package_version("escapement-db"), **environment()},
        "server": {"address": client.base_url},
    }
    server = document["server"]
    try:
        info = get_json(client, "/diagnostics")
    except requests.HTTPError as exc:
        status = exc.response.status_code
        server.update(reachable=True, error=f"GET /diagnostics returned HTTP {status}")
        return document
    except requests.JSONDecodeError:
        server.update(reachable=True, error="Invalid diagnostics response")
        return document
    except requests.RequestException as exc:
        server.update(reachable=False, error=f"could not connect: {type(exc).__name__}")
        return document
    server["reachable"] = True
    if not isinstance(info, dict) or not isinstance(info.get("observation"), dict):
        server["error"] = "Missing operational observation"
        return document

    server.update({key: info.get(key) for key in ("versions", "environment", "storage", "resources")})
    sample = validated(info["observation"])
    for key in ("observed_at", "issues", "unavailable", "engine", "memory", "actors",
                "startup", "transforms", "drivers"):
        server[key] = sample[key]
    if transform is not None:
        found, error = _call(lambda: client.inspect_transform(transform, definition=False)["transform"],
                             "no transform of this name is installed")
        document["target"] = {"kind": "transform", "name": transform,
                              **({"error": error} if found is None else {"inspection": found})}
    elif driver is not None:
        found, error = _call(lambda: get_json(client, f"/drivers/inspect?name={_quote(driver)}")["driver"],
                             "no driver of this name is running")
        document["target"] = {"kind": "driver", "name": driver,
                              **({"error": error} if found is None else {"inspection": found})}
    return document


def _quote(text):
    from urllib.parse import quote

    return quote(text, safe="")


# --------------------------------------------------------------------------
# Text: `acquirium doctor`
# --------------------------------------------------------------------------

_W = 22


def _row(label, value):
    return f"  {label:<{_W}} {value}".rstrip()


def _counts(statuses):
    found = Counter(statuses)
    return ", ".join(f"{count} {status}" for status, count in sorted(found.items()))


def _resource(name, entry):
    value, default = entry.get("value"), entry.get("default")
    if name == "duckdb_memory_limit" and value is None:
        return "DuckDB default (buffer manager only)"
    shown = f"{value:,}" if isinstance(value, int) else str(value)
    if name == "build_workers" and default:
        return f"{shown} (default: same as live_workers)"
    return f"{shown}{' (default)' if default else ''}"


def _startup_line(startup):
    if not startup:
        return "unknown"
    if not startup.get("installed"):
        return "still installing the configuration"
    if startup.get("resolved"):
        return "configuration installed by a later reload"
    if startup.get("error"):
        return "startup reported an error"
    return "configuration installed"


def _engine_line(engine):
    if not engine:
        return "unknown"
    parts = []
    if "pending" not in engine:
        parts.append("pending requests unknown")
    elif engine["pending"]:
        parts.append(f"{engine['pending']} request(s) pending")
    if engine.get("backfilling"):
        parts.append(f"backfilling {engine['backfilling'].get('instances_remaining', '?')} instance(s)")
    return "; ".join(parts) or "no pending requests"


def _memory_lines(memory):
    """Keep process scopes separate. Shared pages can appear in several RSS values."""
    def mib(value):
        return "unavailable" if value is None else f"{value / 2**20:,.1f} MiB"

    process = memory["server"]
    yield _row(f"Server PID {process['pid']}", f"RSS {mib(process['rss_bytes'])} current, "
               f"{mib(process['peak_rss_bytes'])} peak")
    children = memory["descendants"]
    if children is None:
        yield _row("Child processes", "unavailable")
    elif children:
        yield "  Workers and other descendants (shared pages may appear more than once)"
        for child in children:
            yield _row(f"PID {child['pid']}", f"RSS {mib(child['rss_bytes'])} current")


def doctor(document: dict) -> list[str]:
    """The text `acquirium doctor` prints."""
    client, server = document["client"], document["server"]
    lines = ["Client", _row("Acquirium", client["acquirium"] or "not installed"),
             _row("Escapement", client["escapement"] or "not installed"),
             _row("Python", f"{client['python']} ({client['implementation']})"),
             _row("Operating system", f"{client['os']} {client['machine']}"), "",
             f"Server  {server['address']}"]
    if not server.get("reachable"):
        lines.append(_row("Health", f"unreachable: {server.get('error')}"))
        return lines
    if server.get("error"):
        lines.append(_row("Diagnostics failed", server["error"]))
        return lines
    versions = server.get("versions") or {}
    lines.append(_row("Health", health(server)))
    if server.get("observed_at"):
        lines.append(_row("Observed", server["observed_at"]))
    lines.append(_row("Acquirium", versions.get("acquirium") or "unknown"))
    lines.append(_row("Escapement", versions.get("escapement") or "unknown"))
    env = server.get("environment")
    lines.append(_row("Python", f"{env['python']} ({env['implementation']})" if env else "unknown"))
    lines.append(_row("Operating system", f"{env['os']} {env['machine']}" if env else "unknown"))
    layout = (server.get("storage") or {}).get("layout")
    lines.append(_row("Storage layout", layout if layout is not None else "not reported by this server"))
    if server.get("unavailable"):
        lines.append(_row("Diagnostics", server["unavailable"]))
    mismatch = _mismatch(document)
    if mismatch:
        lines.append(_row("Warning", mismatch))
    lines.append(_row("Startup", _startup_line(server.get("startup"))))
    lines.append(_row("Engine", _engine_line(server.get("engine"))))
    if server.get("memory"):
        lines.extend(_memory_lines(server["memory"]))
    if server.get("resources"):
        lines += ["", "Resources"] + [_row(name, _resource(name, entry))
                                      for name, entry in server["resources"].items()]
    lines += [""] + _component_lines(server)
    target = document.get("target")
    if target:
        lines += ["", f"{target['kind'].capitalize()} {target['name']}"]
        if "error" in target:
            lines.append(_row("Not available", target["error"]))
        else:
            lines += _target_lines(target, scrubbed=False)
    return lines


def _mismatch(document):
    mine = document["client"]["acquirium"]
    theirs = ((document["server"].get("versions") or {}).get("acquirium"))
    if mine and theirs and mine != theirs:
        return f"client Acquirium {mine} differs from server Acquirium {theirs}"
    return None


def _component_lines(server, *, scrubbed=False):
    """Counts and the components needing attention, for transforms, actors and drivers."""
    clean = scrub if scrubbed else (lambda text: text)
    lines = [_row("Issue", clean(line)) for line in issue_lines(server)]
    if scrubbed and isinstance(server.get("unavailable"), dict):
        for key in ("startup", "actors", "drivers", "transforms"):
            if reason := server["unavailable"].get(key):
                lines.append(_row("Unavailable", f"{key}: {scrub(reason)}"))
    transforms = server.get("transforms")
    if transforms is None:
        lines.append(_row("Transforms", "unknown"))
    else:
        summary = _counts(item.get("status", "unknown") for item in transforms)
        lines.append(_row("Transforms", f"{len(transforms)}: {summary}" if transforms else "none installed"))
        for item in transforms:
            if item.get("status") in ("pausing", "stale", "held", "behind", "pending", "waiting"):
                lines.append(_row("", f"{item['status']:<8} {item['name']}"))
    actors = server.get("actors")
    if actors:
        running, stopped = actors.get("running", []), actors.get("stopped", [])
        total = len(running) + len(stopped)
        lines.append(_row("Actors", f"{total}: {len(running)} running, {len(stopped)} stopped" if total else "none"))
        if stopped:
            lines.append(_row("", f"stopped  {', '.join(stopped)}"))
    else:
        lines.append(_row("Actors", "unknown"))
    drivers = server.get("drivers")
    if drivers is None:
        lines.append(_row("Drivers", "unknown"))
    else:
        summary = _counts("failed" if item["status"].startswith("failed") else item["status"]
                          for item in drivers)
        lines.append(_row("Drivers", f"{len(drivers)}: {summary}" if drivers else "none running"))
    return lines


def _first_line(text):
    return str(text).strip().splitlines()[0] if text and str(text).strip() else ""


def _target_lines(target, *, scrubbed):
    """The selected fields of one transform or driver inspection."""
    clean = scrub if scrubbed else (lambda text: text)
    item = target["inspection"]
    lines = []
    if target["kind"] == "transform":
        lines.append(_row("Status", item.get("status")))
        if item.get("paused"):
            lines.append(_row("Paused", f"{item['paused']['state']} since {item['paused']['since']}"))
        if item.get("paused_upstream"):
            lines.append(_row("Paused upstream", ", ".join(item["paused_upstream"])))
        if item.get("error"):
            lines.append(_row("Error", clean(_first_line(item["error"]))))
        for warning in item.get("warnings", ()):
            lines.append(_row("Warning", clean(warning)))
        for entry in item.get("instances", ()):
            lines.append(_row("Instance", f"{entry['scope']}: {entry['status']}"))
            for label, binding in sorted(entry.get("inputs", {}).items()):
                lines.append(_row("", f"input {label}: {binding.get('status')}, "
                                      f"{len(binding.get('matches', ()))} stream(s) matched"))
            failure = entry.get("failure")
            if failure:
                lines.append(_row("", "progress: " + _progress(failure, clean)))
    else:
        lines.append(_row("Status", item.get("status")))
        lines.append(_row("Started", item.get("started_at")))
        counts = item.get("streams") or {}
        if counts:
            lines.append(_row("Streams", f"{counts.get('active')} active of {counts.get('total')} declared"))
        for warning in item.get("unit_conflicts", ()) or ():
            lines.append(_row("Unit kept", f"{warning['source_id']}/{warning['stream_name']}: driver supplies "
                                           f"{warning['supplied'] or 'no unit'}, the server keeps "
                                           f"{warning['retained'] or 'no unit'}; collection continues"))
    return lines


def _progress(failure, clean):
    """An instance's progress record (``Transforms.inspect``): why it is
    behind, its first unbuilt window and its error."""
    from acquirium.views import when

    parts = []
    if failure.get("reason"):
        parts.append(str(failure["reason"]))
    if "frontier" in failure:
        parts.append(f"next window {when(failure['frontier'])}" if failure["frontier"] is not None
                     else "nothing built yet")
    if failure.get("message"):
        parts.append(clean(_first_line(failure["message"])))
    return "; ".join(parts) or "no pending requests" or "behind"


# --------------------------------------------------------------------------
# Markdown: `acquirium doctor --report`
# --------------------------------------------------------------------------

# Free text in a report can quote configuration or data. Remove connection
# strings, credentials and numbers that may be readings; keep identifiers.
_CONNECTION = re.compile(
    r"\b(?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|redis|rediss|amqps?|mqtts?|tcp|ssl|wss?|"
    r"jdbc:[a-z]+|odbc|timescale(?:db)?)://\S+", re.IGNORECASE)
_USERINFO = re.compile(r"\b([a-z][a-z0-9+.-]*://)[^/\s@]*@", re.IGNORECASE)
# Exceptions can contain JSON or repr(dict) as well as key=value pairs.
# A quoted value can contain escaped delimiters, or end at the truncation
# boundary. In the latter case redact the rest of the line.
_SECRET = re.compile(
    r"""\b((?:[a-z0-9]+[_-])*(?:password|passwd|pwd|(?:client)?secret|(?:access|refresh)?token|api[_-]?key|"""
    r"""access[_-]?key|private[_-]?key|user(?:name)?|dsn|dbname|host))["']?\s*[=:]\s*"""
    r"""(?:"(?:\\.|[^"\\])*(?:"|\\?$)|'(?:\\.|[^'\\])*(?:'|\\?$)|\S+)""", re.IGNORECASE)
_BEARER = re.compile(r"\b(Bearer|Basic)\s+\S+", re.IGNORECASE)
_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?")
_NUMBER = re.compile(r"(?<![\w:/.#-])[-+]?(?:\d+\.\d*|\.\d+|\d+)(?:[eE][-+]?\d+)?(?![\w:/.#-])")


def _redact_credentials(value):
    """Use one set of credential rules for free text and structured fields."""
    value = _SECRET.sub(r"\1=<redacted>", value)
    return _BEARER.sub(r"\1 <redacted>", value)


def scrub(text) -> str:
    """Reduce free text to one line for review before sharing.

    Keeps the first line only, since later lines of an error can hold a
    traceback or a printed frame of readings. Removes connection strings,
    credentials in URLs, ``key=value`` secrets and authorization headers,
    and replaces standalone numbers, which may be readings, with ``<n>``.
    Identifiers keep their digits (``urn:tank:3``, ``probe_2``), and so do
    timestamps.
    """
    line = _first_line(text)[:300]
    line = _CONNECTION.sub("<connection string>", line)
    line = _USERINFO.sub(r"\1<credentials>@", line)
    line = _redact_credentials(line)
    stamps = []

    def keep(match):
        # A placeholder without digits, which the number pattern would replace.
        stamps.append(match.group(0))
        return f"\0{chr(0xE000 + len(stamps) - 1)}\0"

    line = _TIMESTAMP.sub(keep, line)
    line = _NUMBER.sub("<n>", line)
    return re.sub("\0(.)\0", lambda match: stamps[ord(match.group(1)) - 0xE000], line)


def _md(value) -> str:
    """Markdown table cell text."""
    return str(value).replace("|", "\\|") if value not in (None, "") else "unknown"


def _markdown(document, components, details) -> str:
    """A Markdown bug report from a diagnostics document.

    Selects versions, operating systems, resource settings, server and
    deployment status, components needing attention and the target's
    status, bindings, progress and errors, scrubbing every free-text field.
    Ends with fields for the reporter to complete.
    """
    client, server = document["client"], document["server"]
    reachable = server.get("reachable")
    versions = server.get("versions") or {}
    env = server.get("environment") or {}
    layout = (server.get("storage") or {}).get("layout")
    lines = [
        "## Acquirium diagnostic report", "",
        f"Generated locally by `acquirium doctor --report` at {document['generated_at']}. "
        "Nothing was sent. Review it before sharing.", "",
        "### Versions and environment", "",
        "| | Client | Server |", "|---|---|---|",
        f"| Acquirium | {_md(client['acquirium'])} | {_md(versions.get('acquirium')) if reachable else 'unreachable'} |",
        f"| Escapement | {_md(client['escapement'])} | {_md(versions.get('escapement')) if reachable else 'unreachable'} |",
        f"| Python | {_md(client['python'])} ({client['implementation']}) | "
        f"{_python(env) if env else 'unknown'} |",
        f"| Operating system | {_md(client['os'])} {client['machine']} | "
        f"{(_md(env.get('os')) + ' ' + str(env.get('machine'))) if env else 'unknown'} |",
        f"| Storage layout | | {layout if layout is not None else 'not reported'} |", "",
    ]
    mismatch = _mismatch(document)
    if mismatch:
        lines += [f"**Warning:** {mismatch}.", ""]
    if not reachable:
        lines += ["### Server status", "", f"The server could not be reached: "
                  f"{scrub(server.get('error'))}.", ""]
    elif server.get("error"):
        lines += ["### Server status", "", f"Diagnostics failed: {scrub(server['error'])}", ""]
    else:
        if server.get("resources"):
            lines += ["### Resource settings", ""]
            lines += [f"- `{name}`: {_resource(name, entry)}" for name, entry in server["resources"].items()]
            lines.append("")
        startup = server.get("startup") or {}
        lines += ["### Server and deployment status", "",
                  f"- Health: {health(server)}", f"- Startup: {scrub(_startup_line(startup))}",
                  f"- Engine: {scrub(_engine_line(server.get('engine'))) if server.get('engine') else 'unknown'}"]
        lines += _bullets(components)
        lines.append("")
    target = document.get("target")
    if target:
        lines += [f"### {target['kind'].capitalize()} `{target['name']}`", ""]
        if "error" in target:
            lines.append(f"- Not available: {scrub(target['error'])}")
        else:
            lines += _bullets(details)
        lines.append("")
    lines += ["### Reproduction steps", "", "1. ", "", "### Expected behavior", "", "", "### Actual behavior", "", ""]
    return "\n".join(lines)


def _python(env):
    """``3.12.14 (CPython)``, or the version alone from a server that does
    not report its implementation."""
    implementation = env.get("implementation")
    return f"{_md(env.get('python'))} ({implementation})" if implementation else _md(env.get("python"))


def _bullets(rows):
    """Markdown bullets from the terminal's ``_row`` lines: ``- Label: value``,
    with a row that has no label nested under the one before it."""
    bullets = []
    for row in rows:
        label, value = row[2:2 + _W].strip(), row[2 + _W:].strip()
        if not label and not value:
            continue
        bullets.append(f"- {label}: {value}" if label else f"  - {value}")
    return bullets


def report_document(document: dict) -> dict:
    """Export only the same safe fields used by the Markdown renderer."""
    document = _export(document)
    server, target = document["server"], document.get("target")
    components = [] if server.get("error") else _component_lines(server, scrubbed=True)
    details = _target_lines(target, scrubbed=True) if target and "inspection" in target else []
    return {"markdown": _markdown(document, components, details), "client": document["client"],
            "server": {key: document["server"].get(key) for key in (
                "reachable", "versions", "environment", "storage", "resources")},
            "health": health(document["server"]),
            "status": [line.strip() for line in components],
            "target": None if not target else {
                "kind": target["kind"], "name": target["name"],
                "error": scrub(target["error"]) if "error" in target else None,
                "lines": [line.strip() for line in details]}}


_PRIVATE = re.compile(
    r"(?i)(?:[a-z][a-z0-9+.-]*://[^\s]+|(?<!\w)(?:[A-Z]:[\\/]|/|~\/|\.\.?/)[^\s]+|"
    r"\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b|\b[a-z][\w.-]*:\d{2,5}\b)")


def _export(document):
    """Apply one allowlist to both formats. Drop paths and addresses even in nested error details."""
    def clean(value):
        if isinstance(value, dict):
            return {clean(key): clean(item) for key, item in value.items()
                    if key not in {"address", "spec", "location", "definition", "matches_raw"}}
        if isinstance(value, list):
            return [clean(item) for item in value]
        if isinstance(value, str):
            value = _redact_credentials(value)
            return _PRIVATE.sub("<redacted>", _CONNECTION.sub("<connection string>", value))
        return value

    def select(source, names):
        return {key: source[key] for key in names if key in source}

    env = ("python", "implementation", "os", "machine")
    versions = ("acquirium", "escapement")
    server = document["server"]
    safe = select(server, ("reachable", "error", "engine", "startup", "actors", "transforms", "drivers", "issues"))
    # Only the filtered component lines reach the shared report.
    safe["unavailable"] = server.get("unavailable")
    for key, names in (("environment", env), ("versions", versions), ("storage", ("layout",))):
        safe[key] = select(server.get(key) or {}, names)
    resources = server.get("resources") or {}
    safe["resources"] = {key: select(resources[key], ("value", "default"))
                         for key in ("live_workers", "build_workers",
                                     "duckdb_memory_limit", "max_pending_requests")
                         if isinstance(resources.get(key), dict)}
    return clean(dict(generated_at=document["generated_at"], client=select(document["client"], env + versions),
                      server=safe, target=document.get("target")))


def report(document: dict) -> str:
    """Render an allowlisted Markdown report locally."""
    return report_document(document)["markdown"]

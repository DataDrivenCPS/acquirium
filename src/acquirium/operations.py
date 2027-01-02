"""Sample server components independently and report factual issues.

Only the transform counts share a plan snapshot. An unavailable component
leaves its own field empty without discarding the rest of the observation.
"""
from datetime import datetime, timezone


def _check_section(key, value):
    """Check the fields used by issue classification and text output."""
    import math

    def require(item, kind):
        if not isinstance(item, kind):
            raise ValueError(f"unexpected {type(item).__name__} in {key}")

    if key in ("engine", "actors", "startup", "memory", "server", "resources"):
        require(value, dict)
    if key in ("drivers", "transforms", "issues"):
        require(value, list)
        for row in value:
            require(row, dict)
            if key == "issues":
                for field in ("severity", "component", "message"):
                    require(row[field], str)
                continue
            require(row["name"], str)
            if key == "drivers":
                require(row["status"], str)
                require(row.get("activity", {}), dict)
            else:
                require(row.get("status", "unknown"), str)
                require(row["instances"], int)
                require(row["instance_statuses"], dict)
                for count in row["instance_statuses"].values():
                    require(count, int)
                if row.get("paused"):
                    require(row["paused"]["state"], str)
                    require(row["paused"]["since"], int)
                for name in row.get("paused_upstream", []):
                    require(name, str)
    elif key == "startup":
        if value.get("error"):
            require(value["error"], str)
        require(value.get("failed_drivers", []), list)
        for name in value.get("failed_drivers", []):
            require(name, str)
    elif key == "actors":
        for field in ("running", "stopped", "failed"):
            require(value[field], list)
            for name in value[field]:
                require(name, str)
        require(value.get("failures", {}), dict)
        for reason in value.get("failures", {}).values():
            require(reason, str)
    elif key == "engine":
        if value.get("backfilling") is not None:
            require(value["backfilling"]["instances_remaining"], int)
    elif key == "server":
        for field in ("acquirium", "escapement", "python", "implementation", "os", "machine"):
            require(value[field], (str, type(None)))
    elif key == "resources":
        for entry in value.values():
            require(entry, dict)
            require(entry["default"], bool)
            require(entry["value"], (int, str, type(None)))
    elif key == "memory":
        server = value["server"]
        if server["peak_rss_bytes"] is not None:
            require(server["peak_rss_bytes"], int)
        for process in [server, *(value["descendants"] or [])]:
            require(process["pid"], int)
            if process["rss_bytes"] is not None:
                require(process["rss_bytes"], int)
    elif key == "uptime":
        if not math.isfinite(value):
            raise ValueError("invalid uptime")
    elif key == "reachable":
        require(value, bool)
    elif key == "observed_at":
        require(value, str)


def observe(readers):
    """Call each local reader once. Preserve successful sections on failure."""
    data = dict(observed_at=datetime.now(timezone.utc).isoformat(), reachable=True,
                unavailable={}, issues=[])
    for key, read in readers.items():
        try:
            data[key] = read()
            _check_section(key, data[key])
        except Exception as exc:
            data[key] = None
            data["unavailable"][key] = f"{type(exc).__name__}: {exc}"
    data["issues"] = issues(data)
    return _with_errors(data)


def _with_errors(data):
    """Derive the JSON shortcut from the same issues used for health checks."""
    data["errors"] = [item for item in data["issues"] if item["severity"] == "error"]
    return data


def issues(data):
    """Report known faults and intentional pauses. Lag alone is progress."""
    found = []

    def add(severity, component, code, message, name=None):
        found.append(dict(severity=severity, component=component, code=code, message=message, name=name))

    for key in ("fault", "evaluator_fault", "upkeep_fault", "prune_fault"):
        if fault := (data.get("engine") or {}).get(key):
            add("error", "engine", key, str(fault))
    startup = data.get("startup") or {}
    if startup.get("error") and not startup.get("resolved"):
        add("error", "server", "startup", startup["error"])
    running = {row["name"] for row in data.get("drivers") or []}
    for name in startup.get("failed_drivers", []):
        if name not in running:
            add("error", "driver", "startup", "Configured driver failed to start", name)
    for row in data.get("transforms") or []:
        counts = row["instance_statuses"]
        name = row["name"]
        if failed := counts.get("failed"):
            detail = f": {row['error']}" if row.get("error") else ""
            add("error", "transform", "failed", f"{failed} failed instances{detail}", name)
        elif row.get("error"):
            add("error", "transform", "planning", row["error"], name)
        if row.get("paused"):
            add("info", "transform", "paused", "Paused by operator", name)
        if ambiguous := counts.get("ambiguous"):
            add("warning", "transform", "ambiguous", f"{ambiguous} ambiguous scopes", name)
    for row in data.get("drivers") or []:
        name = row["name"]
        if row["status"].startswith("failed"):
            add("error", "driver", "exit", row["status"], name)
        if warnings := row.get("unit_warnings"):
            add("warning", "driver", "unit_conflict",
                f"{warnings} stream(s) keep a corrected unit; collection continues", name)
        if refused := row.get("refused_files"):
            add("warning", "driver", "refused_files",
                f"{refused} file(s) refused and skipped until they change; see acquirium driver inspect {name}", name)
        if row.get("activity", {}).get("failing"):
            add("error", "driver", "collection", "Latest collection failed", name)
        if row.get("activity", {}).get("write_failing"):
            add("error", "driver", "submission", "Latest submission unacknowledged", name)
    for name in (data.get("actors") or {}).get("failed", []):
        reason = data["actors"].get("failures", {}).get(name, "Actor process exited")
        add("error", "actor", "setup" if reason.startswith("failed to start") else "exit", reason, name)
    return found


class Status(dict):
    """One JSON-compatible observation. No attribute access refreshes it."""

    def __getattr__(self, key):
        try:
            return self[key]
        except KeyError:
            raise AttributeError(key) from None

    def __repr__(self):
        return "\n".join(render(self))

    def exit_code(self, check=False):
        """Missing observations take precedence over operational failures."""
        if self.unavailable or not self.reachable:
            return 3
        return int(check and health(self) == "errors")


def status(client, *, verbose=False):
    """Read a single report. A failed request cannot establish calculation failure."""
    import requests
    from acquirium.Client.client import get_json

    try:
        payload = get_json(client, "/status", params={"verbose": verbose})
        if not isinstance(payload, dict):
            raise ValueError("expected a status document")
        result = Status(payload)
    except (requests.RequestException, ValueError) as exc:
        result = Status(reachable=getattr(exc, "response", None) is not None,
                        unavailable={"status": str(exc)})
    sections = ("engine", "drivers", "actors", "transforms", "startup", "uptime", "observed_at", "reachable", "issues")
    if verbose:
        from acquirium.internals.versions import environment
        result["client"] = environment()
        sections += ("server", "resources", "memory")
    if not isinstance(result.get("unavailable"), dict):
        result["unavailable"] = {"status": "missing availability information"}
    for key in sections:
        if result.get(key) is None:
            result["unavailable"].setdefault(key, "missing observation")
            result[key] = None
        else:
            try:
                _check_section(key, result[key])
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                result.unavailable[key] = f"invalid observation ({exc})"
                result[key] = None
    # Keep partial counters available without reporting missing values as zero.
    if result.engine is not None:
        missing = [key for key in ("pending", "evaluated", "eligible") if key not in result.engine]
        if missing:
            result.unavailable["engine"] = f"missing {', '.join(missing)}"
    result["issues"] = result["issues"] or []
    return _with_errors(result)


def health(data):
    """An incomplete sample cannot establish overall health."""
    if not data.get("reachable"):
        return "unreachable"
    if data.get("unavailable") or "issues" not in data:
        return "incomplete"
    severities = {item["severity"] for item in data["issues"]}
    if "error" in severities:
        return "errors"
    return "warnings" if "warning" in severities else "ok"


def issue_lines(data):
    """Include the affected component and name alongside each reason."""
    for item in data.get("issues", ()):
        subject = f"{item['component']} {item.get('name') or ''}".rstrip()
        yield f"{item['severity'].upper()}  {subject}  {item['message']}"


def _resource(name, entry):
    """Show inherited worker counts and the scope of the DuckDB limit."""
    value, default = entry.get("value"), entry.get("default")
    if name == "duckdb_memory_limit":
        if value is None:
            return "set by ESCAPEMENT_DUCKDB_MEMORY_LIMIT (buffer manager only)"
        shown = f"{value / 2**30:.1f} GiB" if isinstance(value, int) else value
        return f"{shown}{' (default: a quarter of memory)' if default else ''}"
    shown = f"{value:,}" if isinstance(value, int) else str(value)
    if name == "build_workers" and default:
        return f"{shown} (default: same as live_workers)"
    return f"{shown}{' (default)' if default else ''}"


def _memory_lines(memory):
    """Keep process scopes separate. Shared pages can appear in several RSS values."""
    def _row(label, value):
        return f"  {label:<22} {value}"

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


def render(data):
    """Format a single observation without further requests."""
    lines = [f"Acquirium   {health(data).capitalize()}   {data.observed_at or ''}"]
    if data.uptime is not None:
        lines.append(f"Uptime      {int(data.uptime) // 3600}h {int(data.uptime) // 60 % 60}m")
    if "client" in data:
        for label in ("client", "server"):
            if env := data[label]:
                lines.append(f"{label.title()}   Acquirium {env['acquirium']}   Escapement {env['escapement']}   "
                             f"{env['implementation']} {env['python']}   {env['os']} {env['machine']}")
        if data.engine and (layout := data.engine.get("layout")) is not None:
            lines.append(f"Storage layout   {layout}")
        for name, setting in (data.resources or {}).items():
            lines.append(f"  {name}   {_resource(name, setting)}")
        if data.memory:
            lines.extend(_memory_lines(data.memory))
    if data.engine and "engine" not in data.unavailable:
        engine = data.engine
        builds = (engine.get("backfilling") or {}).get("instances_remaining", 0)
        lines += ["", f"Pending writes and requests   {engine['pending']}",
                  f"Evaluation   {engine['evaluated']} through eligible epoch {engine['eligible']}",
                  f"Background builds   {builds:,} instances remaining"]
    if data.actors is not None and "actors" not in data.unavailable:
        lines.append(f"Actors   {len(data.actors['running'])} running, {len(data.actors['stopped'])} stopped")
    if data.drivers is not None:
        lines.append(f"Drivers   {len(data.drivers)}")
        for driver in data.drivers:
            lines.append(f"  {driver['name']}   {driver['status']}")
            lines.extend(activity_lines(driver))
    if data.transforms is not None:
        from acquirium.views import summary_table
        lines.append(f"Transforms   {len(data.transforms)} installed")
        if data.transforms:
            lines.extend(summary_table(data.transforms))
    lines.extend(issue_lines(data))
    lines.extend(f"Unavailable  {key}  {why}" for key, why in data.unavailable.items())
    return lines


def activity_lines(driver):
    """Show reported collection times separately from acknowledged submissions."""
    return [f"    {key.replace('_', ' ')}   {value if value is not None else 'unknown'}"
            for key, value in driver.get("activity", {}).items() if key.startswith("last_")]

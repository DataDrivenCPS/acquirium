"""Explicit observations. Handles keep only the client and the data already read."""

from urllib.parse import quote

from .streams import Stream


class TransformPreview(list):
    """Iterate requested declarations in caller order. Print the whole impact."""

    def __init__(self, declarations, reports):
        self.reports = reports
        by_name = {report["name"]: report for report in reports}
        super().__init__(by_name[item.name] for item in declarations)

    def __repr__(self):
        from acquirium.views import deployment_preview

        lines = deployment_preview(self.reports)
        for report in self.reports:
            lines.extend(f"{report['name']}: {warning}" for warning in report.get("warnings", []))
        return "\n".join(lines)


class RecomputePreview(dict):
    """Confirm the reviewed selection, even when the caller used generators."""

    def __init__(self, client, report):
        from copy import deepcopy

        super().__init__(report)
        self._client = client
        # Keep the server's normalized selection independent of edits to the report.
        self._expect = deepcopy(report["expect"])

    def __repr__(self):
        from acquirium.views import recompute_preview

        return "\n".join(recompute_preview(self))

    def run(self, *, request_id: str | None = None):
        """Submit this selection. The server rejects a stale plan or changed targets."""
        selected = self._expect["selection"]
        return self._client.recompute(selected["transform"], selected["scopes"], selected["ranges"],
                                      request_id=request_id, expect=self._expect)


class TransformHandle:
    """Follow a name across removal and reinstallation on this server."""

    def __init__(self, client, summary):
        self.client = client
        self.summary = summary
        self.name = summary["name"]

    def __repr__(self):
        return f"<{self.name} at epoch {self.summary['epoch']} {self.summary['instance_statuses']}>"

    def status(self):
        """Return a new summary, or None while the name is absent."""
        rows = self.client.list_transforms(self.name)["transforms"]
        return next(iter(rows), None)

    def wait(self, timeout=None):
        """Wait for this observation's installation and input epoch, all its scopes."""
        def read(**options):
            return self.client.build_progress(self.summary["target"],
                                              {self.name: self.summary["generation"]}, single=True, **options)
        return wait_for(read, timeout)

    def instances(self, *, status=None, scope=None):
        """Read full details for matching instances."""
        report = self.client.inspect_transform(self.name, status=status, scope=scope, definition=False)
        return report["transform"]["instances"]

    def instance(self, scope):
        """Fetch one scope and bind its output stream handles."""
        rows = self.instances(scope=scope)
        if not rows:
            raise KeyError(scope)
        return Instance(self, rows[0])

    def history(self, *, after=None, limit=32, scope=None):
        """Plan changes in the latest limit epochs or the range following after."""
        return self._records("history", after, limit, scope)

    def activity(self, *, after=None, limit=32, scope=None):
        """Recorded pass outcomes in the latest limit epochs or the range following after."""
        return self._records("activity", after, limit, scope)

    def _records(self, kind, after, limit, scope):
        """Keep the first published boundary even as new writes arrive between requests."""
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be a positive number of epochs")

        page_size = 256

        def page(cursor, count):
            return self.client.observation(f"transforms/{quote(self.name, safe='')}", kind=kind,
                                           after=cursor, limit=min(count, page_size), scope=scope)

        first = page(after, limit)
        if limit <= page_size:
            return first

        # With no cursor we already have the tail. Otherwise we have the
        # beginning. Fetch only the missing epochs, including empty pages.
        latest = first["latest"]
        if after is None:
            start, end = max(0, latest - limit), first["after"]
        else:
            start, end = first["through"], min(latest, after + limit)
        extra = [page(i, end - i) for i in range(start, end, page_size)]
        pages = extra + [first] if after is None else [first] + extra
        return dict(first, after=pages[0]["after"], through=pages[-1]["through"],
                    retention=max(p["retention"] for p in pages),
                    events=[event for p in pages for event in p["events"]],
                    unavailable=[epoch for p in pages for epoch in p["unavailable"]])


class Instance:
    """One named scope. Outputs belong to the observation at construction."""

    def __init__(self, transform, row):
        self.transform = transform
        self.scope = row["scope"]
        self.observation = row
        self.outputs = {port: Stream(uri, transform.client) for port, uri in row.get("outputs", {}).items()}

    def __repr__(self):
        return f"<{self.transform.name} {self.scope} {self.observation['status']}>"

    def status(self):
        """Read this scope again. An unmatched scope may have no outputs."""
        return next(iter(self.transform.instances(scope=self.scope)), None)


def handles(client, summaries):
    """Index a single response without doing another read."""
    return {row["name"]: TransformHandle(client, row) for row in summaries}


def deadline_for(timeout):
    """Zero requests one ordinary observation without any polling."""
    import math
    import time

    if timeout is not None and (not math.isfinite(timeout) or timeout < 0):
        raise ValueError("timeout must be nonnegative and finite")
    return time.monotonic() + timeout if timeout else None


def wait_for(read, timeout):
    """Pass the remaining budget to requests and reject late replies.

    Requests limits connection and read inactivity separately. A response
    can keep arriving beyond either limit, so check again after decoding.
    """
    import time
    import requests

    # Check short installs promptly and avoid polling long builds at the same rate.
    interval = 0.125
    deadline = deadline_for(timeout)
    while True:
        options = {}
        if deadline is not None:
            left = deadline - time.monotonic()
            if left <= 0:
                break
            options["timeout"] = left
        try:
            status = read(**options)
        except requests.Timeout as exc:
            if deadline is None:
                raise
            raise TimeoutError("Observation timed out. Server work continues.") from exc
        left = interval if deadline is None else deadline - time.monotonic()
        if left < 0:
            break
        if status["state"] not in ("evaluating", "building"):
            return status
        if timeout == 0 or left == 0:
            break
        time.sleep(min(interval, left))
        interval = min(2.0, interval * 2)
    raise TimeoutError("Wait timed out. Server work continues.")


class Deployment(dict):
    """Installation response plus a fixed target. The original JSON stays accessible."""

    def __init__(self, client, report):
        super().__init__(report)
        self.client = client
        plan = report["transforms"]
        self.added = plan["added"]
        self.removed = plan["removed"]
        self.changed = plan.get("changed")
        self.unchanged = plan.get("unchanged")
        # Even if another write published during adoption, use this
        # deployment's input epoch for an individual transform barrier.
        self.transforms = handles(client, [dict(row, target=plan["epoch"]) for row in plan["transforms"]])
        self.installed = "receipt" not in report
        self.failed_actors = report.get("actors", {}).get("failed", {})
        self.receipt = report.get("receipt", plan.get("published_receipt"))
        self.epoch = plan.get("epoch")
        self.generations = plan.get("generations", {})

    def __repr__(self):
        if not self.installed:
            return f"<Deployment admitted {self.receipt}, retry reload for actors>"
        return (f"<Deployment installed at epoch {self.epoch}, added={self.added}, "
                f"removed={self.removed}, changed={self.changed}, unchanged={self.unchanged}, "
                f"failed_actors={list(self.failed_actors)}>")

    def status(self):
        """Check the changed calculations and affected readers at one snapshot."""
        return self._read()

    def _read(self, **options):
        """Use the same budget before and after publication."""
        if not self.installed:
            # The original request never reconciled actors. Publication alone
            # cannot turn that receipt into a completed configuration install.
            return dict(state="admitted", receipt=self.receipt, retry_reload=True,
                        published=self.client.engine_status(**options)["applied"] >= self.receipt["sequence"])
        return self.client.build_progress(self.epoch, self.generations, **options)

    def wait(self, timeout=None):
        """Return a terminal observation, including blockers. Timeout leaves work intact."""
        return wait_for(self._read, timeout)


class DriverHandle:
    """A driver health observation, sampled in the current child process."""

    def __init__(self, client, row):
        self.client = client
        self.name = row["name"]
        self.observation = row
        activity = row.get("activity", {})
        self.last_attempt = activity.get("last_attempt")
        self.last_success = activity.get("last_success")
        self.last_write = activity.get("last_write")
        self.last_error = activity.get("last_error")
        self.last_write_error = activity.get("last_write_error")
        self.last_rows = activity.get("last_rows")

    def __repr__(self):
        return f"<Driver {self.name} {self.observation['status']} last_success={self.last_success}>"

    def status(self):
        """Read a new observation of this name. A stopped driver may be absent."""
        return drivers(self.client).get(self.name)


def drivers(client):
    """One explicit read of the supervised drivers."""
    from .client import get_json
    return {row["name"]: DriverHandle(client, row) for row in get_json(client, "/drivers/list")["drivers"]}

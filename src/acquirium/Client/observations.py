"""Explicit observations. Handles keep only the client and the data already read."""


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
    """Wait for one observed generation across all its scopes."""

    def __init__(self, client, summary):
        self.client = client
        self.summary = summary
        self.name = summary["name"]

    def wait(self, timeout=None):
        """Wait for this observation's installation and input epoch, all its scopes."""
        def read(**options):
            return self.client.build_progress(self.summary["target"],
                                              {self.name: self.summary["generation"]}, single=True, **options)
        return wait_for(read, timeout)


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

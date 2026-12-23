"""`acquirium reload --dry-run`: the deployment preview as text, and as the
document it is drawn from."""

import json

from typer.testing import CliRunner

from acquirium import cli

DAY = 86_400 * 10**9
JAN_1_2024 = 1_704_067_200 * 10**9
JAN_1_2025 = JAN_1_2024 + 366 * DAY
FEB_1_2025 = JAN_1_2025 + 31 * DAY
MAR_1_2025 = FEB_1_2025 + 28 * DAY
HOUR = 3600 * 10**9


def work(change, *, reasons=(), calculate=(), retract=(), windows=0, input_rows=0, output_rows=0,
         affected_by=(), within_limits=True, potential=(), potential_windows=0, potential_rows=0,
         uncertain=False, sequential=False):
    """One instance's preview work, as the server reports it."""
    found = [r[0] for r in [*calculate, *retract, *potential]]
    return {"change": change, "reasons": list(reasons), "windows": windows, "input_rows": input_rows,
            "output_rows": output_rows, "calculate": [list(r) for r in calculate],
            "retract": [list(r) for r in retract], "may_change": bool(affected_by),
            "affected_by": [{"transform": t, "scope": s} for t, s in affected_by],
            "within_limits": within_limits,
            "potential": {"anchors": [list(r) for r in potential], "windows": potential_windows,
                          "input_rows": potential_rows, "uncertain": uncertain},
            "sequential": sequential, "earliest": min(found) if found else None}


def report(name, *instances, code=None, fields=None):
    return {"name": name, "changes": [], "warnings": [], "fields": fields or {}, "code": code,
            "instances": [{"scope": scope, "status": "ready", "inputs": {}, "work": w, "changes": changes,
                           "outputs": {"value": f"{name.lower()}_{scope.split()[0].lower()}"}}
                          for scope, w, changes in instances]}


EH, LIB = "Engineering Hall", "Library"
RESULT = {"ok": True, "transforms": {"added": [], "removed": [], "transforms": [
    report("Cleaning", *[(scope, work(
        "redefined", reasons=["function_changed"], calculate=[(JAN_1_2025, FEB_1_2025)],
        windows=744, input_rows=8928, output_rows=744), {}) for scope in (EH, LIB)],
        code={"fingerprint": "f", "changed": ["helpers.py → remove_outliers"], "distributions": {},
              "runtime": [], "widened": []}),
    # Reads an hour back, so the change reaches one window further.
    report("HourlyMean", *[(scope, work(
        "unchanged", affected_by=[("Cleaning", scope)], potential=[(JAN_1_2025, FEB_1_2025 + HOUR)],
        potential_windows=745, potential_rows=8940), {}) for scope in (EH, LIB)]),
    report("PCAScore", (EH, work(
        "rebound", reasons=["activity_changed"], retract=[(JAN_1_2024, JAN_1_2025)], output_rows=8784),
        {"active_from": [JAN_1_2024, JAN_1_2025]})),
    # A running total of the score: one changed window carries on.
    report("FaultAlarm", (EH, work(
        "unchanged", affected_by=[("PCAScore", EH)], potential=[(JAN_1_2024, MAR_1_2025)],
        potential_windows=10_200, potential_rows=10_200, sequential=True), {})),
    report("Rollup", (EH, work(
        "unchanged", affected_by=[("HourlyMean", EH), ("HourlyMean", LIB)],
        potential=[(JAN_1_2025, FEB_1_2025 + DAY)], potential_windows=32, potential_rows=1490,
        uncertain=True), {})),
    report("Archive", *[(f"Room {k}", work("unchanged"), {}) for k in range(8)]),
]}, "actors": {"added": [], "removed": [], "changed": []}}


def run(monkeypatch, args):
    requests = []

    class Client:
        base_url = "http://test"

        def reload(self, *, dry_run=False, allow_replacement=False):
            requests.append(dry_run)
            return RESULT

    monkeypatch.setattr(cli, "_server_client", lambda *args: Client())
    result = CliRunner().invoke(cli.app, args)
    assert result.exit_code == 0, result.output
    return result.output, requests


def test_dry_run_explains_direct_and_downstream_work(monkeypatch):
    """By default: the totals, then per transform the direct work and,
    apart, what readers may do, then what the counts cannot say."""
    output, requests = run(monkeypatch, ["reload", "--dry-run"])
    assert requests == [True]
    assert output == """\
Deployment preview
  2 redefined · 1 rebound · 4 potentially affected downstream · 8 unchanged

Summary
  Direct               2 transforms, 3 instances: ≤ 1,488 windows, ≤ 17,856 input rows
  Retract              1 range in 1 instance, 8,784 stored output rows
  Potential            3 transforms, 4 instances: ≤ 11,722 windows, ≤ 29,570 input rows
  Earliest             2024-01-01

Direct
  Cleaning             2 instances, redefined · ≤ 1,488 windows · ≤ 17,856 input rows
                       calculates 2 ranges from 2025-01-01, replacing ≤ 1,488 stored rows
                       2 output streams (value)
                       Function changed: helpers.py → remove_outliers
  PCAScore             rebound
                       retracts 1 range from 2024-01-01 (8,784 stored rows)
                       1 output stream (value)
                       active_from: 2024-01-01 → 2025-01-01

Potential downstream work: only where what it reads changes
  FaultAlarm           1 instance via PCAScore · ≤ 10,200 windows
                       1 range from 2024-01-01
  HourlyMean           2 instances via Cleaning · ≤ 1,490 windows
                       2 ranges from 2025-01-01
  Rollup               1 instance via HourlyMean · ≤ 32 windows
                       1 range from 2025-01-01

Warnings
  FaultAlarm reads its own output: once a result changes from 2024-01-01, it carries on past the
    ranges shown until results stop changing. Where it stops is not known in advance.
  Rollup: an input may get output where none is stored now, so it may evaluate windows these counts
    do not include.
"""


def test_dry_run_verbose_lists_every_instance_and_range(monkeypatch):
    output, _ = run(monkeypatch, ["reload", "--dry-run", "--verbose"])
    block = output.split("\nInstances\n")[1].split("\nWarnings\n")[0]
    assert """\
  Rollup / Engineering Hall  (potential)
    May calculate        2025-01-01 – 2025-02-02
    Potential windows    ≤ 32, reading ≤ 1,490 row(s)
    Depends on           HourlyMean / Engineering Hall, HourlyMean / Library
    Outputs              value → rollup_engineering
    Earliest             2025-01-01""" in block
    assert """\
  PCAScore / Engineering Hall  (rebound)
    active_from          2024-01-01 → 2025-01-01
    Retract              2024-01-01 – 2025-01-01
    Existing output rows 8,784""" in block
    # Every instance with work, and none of the unchanged ones.
    assert block.count("  (") == 7 and "Archive" not in block


def test_dry_run_json_is_the_document(monkeypatch):
    output, _ = run(monkeypatch, ["reload", "--dry-run", "--json"])
    assert json.loads(output) == RESULT

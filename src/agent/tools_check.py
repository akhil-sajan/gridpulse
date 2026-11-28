"""P6.6 done-when: run every ops-agent tool against a real failed run. Databricks job.

    tools_check.py <repo_root> <catalog> [run_id]

Without run_id it picks the newest failed run of the daily job (gridpulse_refresh) and
checks that each tool returns sensible evidence for it.
"""

from __future__ import annotations

import datetime as dt
import json
import sys

repo_root, catalog = sys.argv[1], sys.argv[2]
run_id = int(sys.argv[3]) if len(sys.argv) > 3 and sys.argv[3] else None
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from databricks.sdk import WorkspaceClient  # noqa: E402

from src.agent.tools import ops_tools as t  # noqa: E402
from src.agent.tools.sql import Sql  # noqa: E402

WAREHOUSE = "Serverless Starter Warehouse"


def latest_failed_run(w: WorkspaceClient) -> int:
    jobs = [j for j in w.jobs.list() if j.settings.name.endswith("gridpulse_refresh")]
    dev_first = sorted(jobs, key=lambda j: "[dev" not in j.settings.name)
    for job in dev_first:
        for run in w.jobs.list_runs(job_id=job.job_id, completed_only=True, limit=25):
            if run.state and run.state.result_state and run.state.result_state.value == "FAILED":
                return run.run_id
    raise SystemExit("no failed run of gridpulse_refresh found")


def show(name: str, value) -> None:
    print(f"\n=== {name} ===")
    print(json.dumps(value, indent=2, default=str)[:3000])


def main() -> int:
    w = WorkspaceClient()
    wh = next(x.id for x in w.warehouses.list() if x.name == WAREHOUSE)
    sql = Sql.from_workspace(w, catalog, wh)
    rid = run_id or latest_failed_run(w)
    problems = []

    err = t.get_run_error(w, rid)
    show(f"get_run_error({rid})", err)
    failed = [
        f for f in err["failed_tasks"] if f["state"] in ("FAILED", "TIMEDOUT", "INTERNAL_ERROR")
    ]
    if err["state"] != "FAILED" or not failed or not all(f["error"] for f in failed):
        problems.append("get_run_error: expected failed tasks with error messages")

    start = dt.datetime.fromisoformat(err["start_time"])
    checks = t.get_failed_checks(sql, (start - dt.timedelta(minutes=5)).isoformat())
    show("get_failed_checks(run start)", checks)
    if any(f["task"] == "check_freshness_volume" for f in failed) and not checks["quality_checks"]:
        problems.append("get_failed_checks: the check task failed but no failed check found")

    for table in sorted(t.FRESHNESS_TABLES):
        f = t.get_table_freshness(sql, table)
        print(
            f"freshness {table:38} {f['status']:6} "
            f"age {f['age_hours']} h (limit {f['limit_hours']})"
        )
        if f["age_hours"] is None and not table.endswith("kafka_energy_generation"):
            problems.append(f"get_table_freshness: no data in {table}")

    show(
        "get_recent_schema_changes(bronze.smard_prices, 7)",
        t.get_recent_schema_changes(sql, "bronze.smard_prices", 7),
    )
    q = t.get_quarantine_sample(sql, "silver.stream_quarantine", 3)
    show("get_quarantine_sample(silver.stream_quarantine, 3)", q)
    if not q["sample"]:
        problems.append("get_quarantine_sample: expected the P5.1 test rows")

    print("\nRESULT:", "all tools returned the expected evidence" if not problems else problems)
    if problems:
        raise SystemExit(1)
    return 0


if __name__ == "__main__":
    code = main()
    if code:
        sys.exit(code)

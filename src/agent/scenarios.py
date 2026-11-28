"""Replayable failure scenarios for the ops agent (P6.8).

A scenario (``tests/agent_scenarios/*.json``) is one failure of the daily job, frozen as
the evidence the five read-only tools would return during it, plus the expected answer.
``ScenarioTools`` serves that evidence through the same tool names and argument checks
as the real tools, so the real LLM can investigate it again and again with the same
result: a repeatable test that doesn't break the dev data.

Everything the scenario doesn't override looks like a healthy day: all tables fresh,
nothing quarantined, no schema changes, no failed checks.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

from src.agent.ops_agent import CATEGORIES
from src.agent.tools import ops_tools as t
from src.agent.tools.sql import ToolError, check_table

SCENARIO_DIR = Path(__file__).resolve().parents[2] / "tests" / "agent_scenarios"
REQUIRED = {"id", "title", "how_to_reproduce", "now", "run", "expected"}
EXPECTED = {"root_cause_category", "root_cause", "fix"}
DEFAULT_PARAMETERS = {
    "batch_max_age_hours": {"value": "26", "default": "26"},
    "stream_max_age_hours": {"value": "12", "default": "12"},
}
HEALTHY_AGE_HOURS = {"batch": 5.2, "stream": 0.4}


def load(path: Path) -> dict:
    s = json.loads(path.read_text(encoding="utf-8"))
    missing = REQUIRED - set(s)
    if missing:
        raise ValueError(f"{path.name}: missing {sorted(missing)}")
    if set(s["expected"]) != EXPECTED:
        raise ValueError(f"{path.name}: expected needs exactly {sorted(EXPECTED)}")
    if s["expected"]["root_cause_category"] not in CATEGORIES:
        raise ValueError(f"{path.name}: unknown category {s['expected']['root_cause_category']}")
    for name in s.get("freshness", {}):
        check_table(name, set(t.FRESHNESS_TABLES))
    for name in s.get("quarantine", {}):
        check_table(name, t.QUARANTINE_TABLES)
    for name in s.get("schema_changes", {}):
        check_table(name)
    return s


def load_all(directory: Path = SCENARIO_DIR) -> list[dict]:
    return [load(p) for p in sorted(directory.glob("*.json"))]


def _iso(ts: dt.datetime) -> str:
    return ts.isoformat().replace("+00:00", "Z")


class ScenarioTools:
    """The five tools, answering from a scenario instead of from Databricks."""

    def __init__(self, scenario: dict):
        self.s = scenario
        self.now = dt.datetime.fromisoformat(scenario["now"].replace("Z", "+00:00"))

    def get_run_error(self, run_id: int) -> dict:
        run = self.s["run"]
        if int(run_id) != run["run_id"]:
            raise ToolError(f"RESOURCE_DOES_NOT_EXIST: Run {run_id} does not exist.")
        params = {**DEFAULT_PARAMETERS, **run.get("job_parameters", {})}
        return {
            "job_name": run.get("job_name", "gridpulse_refresh"),
            "job_parameters": params,
            "non_default_parameters": sorted(
                n for n, p in params.items() if p["value"] != p["default"]
            ),
            "state": "FAILED",
            "start_time": run["start_time"],
            "failed_tasks": run["failed_tasks"],
        }

    def get_failed_checks(self, since_ts: str, limit: int = 30) -> dict:
        t._since(since_ts)  # same validation as the real tool
        checks = self.s.get("failed_checks", {})
        return {
            "quality_checks": checks.get("quality_checks", [])[:limit],
            "dbt_tests": checks.get("dbt_tests", [])[:limit],
        }

    def get_table_freshness(self, table: str) -> dict:
        table = check_table(table, set(t.FRESHNESS_TABLES))
        kind = t.FRESHNESS_TABLES[table][1]
        limit = t.dq.DEFAULT_LIMITS_HOURS[kind]
        age = self.s.get("freshness", {}).get(table, HEALTHY_AGE_HOURS[kind])
        return {
            "table": table,
            "newest": _iso(self.now - dt.timedelta(hours=age)),
            "age_hours": age,
            "limit_hours": limit,
            "status": "stale" if age > limit else "fresh",
        }

    def get_quarantine_sample(self, table: str, n: int = 10) -> dict:
        table = check_table(table, t.QUARANTINE_TABLES)
        q = self.s.get("quarantine", {}).get(table, {})
        n = max(1, min(int(n), 20))
        return {
            "table": table,
            "rule_counts_7d": q.get("rule_counts_7d", []),
            "sample": q.get("sample", [])[:n],
        }

    def get_recent_schema_changes(self, table: str, days: int = 7) -> dict:
        table = check_table(table)
        days = max(1, min(int(days), 30))
        change = self.s.get("schema_changes", {}).get(table, {})
        result = {
            "table": table,
            "days": days,
            "compared_with_history": True,
            "note": None,
            "added": change.get("added", []),
            "removed": change.get("removed", []),
            "retyped": change.get("retyped", {}),
        }
        if table in t.RESCUED_DATA_TABLES:
            result["rescued_rows"] = change.get("rescued_rows", {"rescued_rows": 0, "rows": 1920})
        return result

    def as_tools(self) -> dict:
        return {name: getattr(self, name) for name in t.TOOLS}

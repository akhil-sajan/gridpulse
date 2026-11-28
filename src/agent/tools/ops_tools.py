"""The ops agent's tools (P6.6): read-only evidence about a failed GridPulse run.

Each function's docstring is what the LLM reads to decide which tool to call, so it
says what the tool returns and when it is useful. All tools are read-only, return
plain JSON-able dicts / lists, and cap their output (rows and text length).
"""

from __future__ import annotations

import datetime as dt
import re

from src.agent.tools.sql import Sql, ToolError, check_table, cut
from src.utils import dq

QUARANTINE_TABLES = {
    "silver.smard_quarantine",
    "silver.openmeteo_quarantine",
    "silver.stream_quarantine",
}
RESCUED_DATA_TABLES = {
    "bronze.smard_generation",
    "bronze.smard_consumption",
    "bronze.smard_prices",
    "bronze.openmeteo_archive",
    "bronze.openmeteo_forecast",
}
# Silver and gold tables whose freshness the agent may check, with the column that says
# when the data arrived (bronze tables come from dq.FRESHNESS_SOURCES).
EXTRA_FRESHNESS = {
    "silver.smard_generation": ("_file_modified_at", "batch"),
    "silver.smard_prices": ("_file_modified_at", "batch"),
    "silver.openmeteo_weather": ("_file_modified_at", "batch"),
    "silver.stream_energy_generation": ("_ingested_at", "stream"),
    "gold.fact_generation": ("_source_loaded_at", "batch"),
    "gold.fact_price": ("_source_loaded_at", "batch"),
    "gold.fact_solar_forecast": ("scored_at", "batch"),
}
FRESHNESS_TABLES = {**dq.FRESHNESS_SOURCES, **EXTRA_FRESHNESS}
ANSI = re.compile(r"\x1b\[[0-9;]*m")
GENERIC_ERRORS = ("SystemExit", "Workload failed")


def clean(text: str | None) -> str | None:
    """Notebook errors carry terminal colour codes; they only waste the LLM's context."""
    return ANSI.sub("", text) if text else text


def _since(since_ts: str) -> str:
    try:
        return dt.datetime.fromisoformat(since_ts.replace("Z", "+00:00")).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
    except ValueError as exc:
        raise ToolError(
            f"since_ts must be an ISO timestamp, e.g. 2026-11-28T04:00:00Z: {exc}"
        ) from exc


def get_failed_checks(sql: Sql, since_ts: str, limit: int = 30) -> dict:
    """Failed data-quality checks since ``since_ts`` (ISO timestamp, UTC).

    Returns ``{"quality_checks": [...], "dbt_tests": [...]}``:
    - quality_checks: failed freshness and volume checks from ops.data_quality_checks
      (check_type, table_name, measured, threshold, detail, checked_at),
    - dbt_tests: dbt models and tests that failed or errored (ops.dbt_results:
      name, resource_type, status, failures, message, run_at).
    Use it first after a failed daily run to see which checks broke.
    """
    since = _since(since_ts)
    checks = sql.query(
        f"""SELECT checked_at, check_type, table_name, measured, threshold, detail
            FROM {sql.t("ops.data_quality_checks")}
            WHERE status = 'fail' AND checked_at >= TIMESTAMP'{since}'
            ORDER BY checked_at DESC""",
        limit,
    )
    try:
        dbt = sql.query(
            f"""SELECT run_at, name, resource_type, status, failures, message
                FROM {sql.t("ops.dbt_results")}
                WHERE status IN ('fail', 'error') AND run_at >= TIMESTAMP'{since}'
                ORDER BY run_at DESC""",
            limit,
        )
    except ToolError as exc:  # table not created yet (no dbt run since P6.6)
        dbt = [{"note": f"dbt results not available: {exc}"}]
    return {"quality_checks": checks, "dbt_tests": dbt}


def get_run_error(w, run_id: int, max_chars: int = 2000) -> dict:
    """Why a Databricks job run failed: for every task that did not succeed, its name,
    state, error message and the end of its stack trace. Also the run's job parameters
    next to their defaults: a non-default value (e.g. a stricter freshness limit set for
    a test) can explain an alarm by itself.

    ``run_id`` is the job run id (from the failure email or the Jobs UI). Returns
    ``{"job_name", "state", "start_time", "failed_tasks": [{task, state, error,
    trace_tail}]}``. Use it to find the failing step and its exact error.
    """
    run = w.jobs.get_run(int(run_id))
    # A retried task appears once per attempt; keep the last attempt of each task.
    latest: dict[str, object] = {}
    for task in run.tasks or []:
        prev = latest.get(task.task_key)
        if prev is None or (getattr(task, "attempt_number", 0) or 0) >= (
            getattr(prev, "attempt_number", 0) or 0
        ):
            latest[task.task_key] = task
    failed = []
    for task in latest.values():
        state = task.state.result_state.value if task.state and task.state.result_state else None
        if state in (None, "SUCCESS"):
            continue
        entry = {"task": task.task_key, "state": state, "error": None, "trace_tail": None}
        if state in ("FAILED", "TIMEDOUT", "INTERNAL_ERROR"):
            out = w.jobs.get_run_output(task.run_id)
            entry["error"] = cut(clean(out.error), max_chars)
            if out.error_trace:
                entry["trace_tail"] = clean(out.error_trace)[-max_chars:]
            # "SystemExit: 1" says nothing; the script's own output says why it stopped.
            logs = getattr(out, "logs", None)
            if logs and (not out.error or out.error.startswith(GENERIC_ERRORS)):
                entry["output_tail"] = clean(logs)[-max_chars:]
        failed.append(entry)
    params = {
        p.name: {"value": p.value, "default": p.default}
        for p in (getattr(run, "job_parameters", None) or [])
    }
    return {
        "job_name": run.run_name,
        "job_parameters": params,
        "non_default_parameters": sorted(
            n for n, p in params.items() if p["value"] is not None and p["value"] != p["default"]
        ),
        "state": run.state.result_state.value if run.state and run.state.result_state else None,
        "start_time": dt.datetime.fromtimestamp(run.start_time / 1000, dt.UTC).isoformat()
        if run.start_time
        else None,
        "failed_tasks": failed,
    }


def get_recent_schema_changes(sql: Sql, table: str, days: int = 7) -> dict:
    """Columns added, removed or retyped in ``table`` (schema.table) over the last
    ``days`` days, by comparing today's schema with the table's schema back then (Delta
    time travel). For bronze tables it also counts rows from that period whose
    unexpected fields went to ``_rescued_data``. Use it when a source may have changed
    its format.
    """
    table = check_table(table)
    days = max(1, min(int(days), 30))
    now = sql.schema(f"SELECT * FROM {sql.t(table)}")
    try:
        old = sql.schema(
            f"SELECT * FROM {sql.t(table)} TIMESTAMP AS OF date_sub(current_timestamp(), {days})"
        )
        compared = True
        note = None
    except ToolError as exc:
        # e.g. table younger than the window, history cleaned up, or no time travel on
        # this table type: only the current schema and the rescued-data count are known
        old, compared, note = now, False, f"no time travel: {str(exc)[:200]}"
    result = {
        "table": table,
        "days": days,
        "compared_with_history": compared,
        "note": note,
        "added": sorted(set(now) - set(old)),
        "removed": sorted(set(old) - set(now)),
        "retyped": {c: [old[c], now[c]] for c in sorted(set(now) & set(old)) if old[c] != now[c]},
    }
    if table in RESCUED_DATA_TABLES:
        [row] = sql.query(
            f"""SELECT count_if(_rescued_data IS NOT NULL) AS rescued_rows, count(*) AS rows
                FROM {sql.t(table)}
                WHERE _ingested_at >= date_sub(current_timestamp(), {days})"""
        )
        result["rescued_rows"] = row
    return result


def get_quarantine_sample(sql: Sql, table: str, n: int = 10) -> dict:
    """The newest rows that a silver quality rule dropped into quarantine, with the names
    of the rules each row broke (``failed_rules``) and how often each rule fired in the
    last 7 days. ``table``: silver.smard_quarantine, silver.openmeteo_quarantine or
    silver.stream_quarantine. Use it to see what bad input looks like.
    """
    table = check_table(table, QUARANTINE_TABLES)
    n = max(1, min(int(n), 20))
    rows = sql.query(f"SELECT * FROM {sql.t(table)} ORDER BY _quarantined_at DESC", n)
    counts = sql.query(
        f"""SELECT rule, count(*) AS rows_7d
            FROM (SELECT explode(failed_rules) AS rule FROM {sql.t(table)}
                  WHERE _quarantined_at >= date_sub(current_timestamp(), 7))
            GROUP BY rule ORDER BY rows_7d DESC""",
        20,
    )
    return {"table": table, "rule_counts_7d": counts, "sample": rows}


def get_table_freshness(sql: Sql, table: str) -> dict:
    """How old the newest data in ``table`` is, compared with what's expected: daily
    batch sources within 26 hours, the live stream within 12 hours. Returns
    ``{table, newest, age_hours, limit_hours, status}`` with status "fresh" or "stale".
    Use it to tell "the job failed" apart from "a source stopped delivering".
    """
    table = check_table(table, set(FRESHNESS_TABLES))
    expr, kind = FRESHNESS_TABLES[table]
    limit = dq.DEFAULT_LIMITS_HOURS[kind]
    [row] = sql.query(
        f"""SELECT max({expr}) AS newest,
                   round((unix_timestamp(current_timestamp()) - unix_timestamp(max({expr})))
                         / 3600, 1) AS age_hours
            FROM {sql.t(table)}"""
    )
    age = float(row["age_hours"]) if row["age_hours"] is not None else None
    return {
        "table": table,
        "newest": row["newest"],
        "age_hours": age,
        "limit_hours": limit,
        "status": "stale" if age is None or age > limit else "fresh",
    }


TOOLS = {
    "get_failed_checks": get_failed_checks,
    "get_run_error": get_run_error,
    "get_recent_schema_changes": get_recent_schema_changes,
    "get_quarantine_sample": get_quarantine_sample,
    "get_table_freshness": get_table_freshness,
}

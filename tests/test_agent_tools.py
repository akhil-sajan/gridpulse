"""P6.6: the ops agent's tools, against fake SQL results and a fake Jobs API."""

import re
from types import SimpleNamespace as NS

import pytest

from src.agent.tools import ops_tools as t
from src.agent.tools.sql import Sql, ToolError


class FakeSql:
    """Records statements and answers them from a list of (regex, columns, rows)."""

    def __init__(self, answers):
        self.answers, self.seen = answers, []

    def __call__(self, sql):
        self.seen.append(sql)
        for pattern, cols, rows in self.answers:
            if re.search(pattern, sql, re.S):
                if isinstance(rows, Exception):
                    raise rows
                return [(c, "string") if isinstance(c, str) else c for c in cols], rows
        raise AssertionError(f"unexpected SQL: {sql}")


def sql_with(*answers, **kw):
    fake = FakeSql(list(answers))
    return Sql(catalog="gridpulse_dev", execute=fake, **kw), fake


def test_runner_is_read_only_and_capped():
    sql, _ = sql_with((r"SELECT", ["a"], [[i] for i in range(100)]), max_rows=5)
    assert len(sql.query("SELECT a FROM x")) == 5
    for bad in ("DROP TABLE x", "INSERT INTO x VALUES (1)", "DELETE FROM x", "UPDATE x SET a=1"):
        with pytest.raises(ToolError):
            sql.query(bad)


def test_runner_cuts_long_text():
    sql, _ = sql_with((r"SELECT", ["msg"], [["x" * 5000]]), max_chars=100)
    assert sql.query("SELECT msg FROM x")[0]["msg"].endswith("...[cut]")


def test_table_names_from_the_llm_are_checked():
    sql, fake = sql_with()
    for bad in ("silver.x; DROP TABLE y", "x", "other.table", "silver.smard_prices--"):
        with pytest.raises(ToolError):
            t.get_table_freshness(sql, bad)
    with pytest.raises(ToolError, match="allowed"):
        t.get_quarantine_sample(sql, "silver.smard_prices")
    assert fake.seen == []  # nothing reached SQL


def test_get_failed_checks_known_failure():
    sql, fake = sql_with(
        (
            r"data_quality_checks",
            ["checked_at", "check_type", "table_name", "measured", "threshold", "detail"],
            [
                [
                    "2026-11-26T15:59:00",
                    "volume",
                    "silver.smard_generation",
                    "0.004",
                    "0.5",
                    "3872 rows vs 7-day average 934801 (0%, minimum 50%)",
                ]
            ],
        ),
        (
            r"dbt_results",
            ["run_at", "name", "resource_type", "status", "failures", "message"],
            [
                [
                    "2026-11-26T15:12:00",
                    "assert_one_day_joins_without_duplicates",
                    "test",
                    "fail",
                    "1",
                    "Got 1 result",
                ]
            ],
        ),
    )
    out = t.get_failed_checks(sql, "2026-11-26T00:00:00Z")
    assert out["quality_checks"][0]["table_name"] == "silver.smard_generation"
    assert out["dbt_tests"][0]["status"] == "fail"
    assert "TIMESTAMP'2026-11-26 00:00:00'" in fake.seen[0]
    assert "gridpulse_dev.ops.data_quality_checks" in fake.seen[0]
    with pytest.raises(ToolError):
        t.get_failed_checks(sql, "yesterday")


def test_get_failed_checks_without_dbt_table():
    sql, _ = sql_with(
        (r"data_quality_checks", ["checked_at"], []),
        (r"dbt_results", ["x"], ToolError("TABLE_OR_VIEW_NOT_FOUND")),
    )
    out = t.get_failed_checks(sql, "2026-11-26T00:00:00")
    assert "not available" in out["dbt_tests"][0]["note"]


def test_get_run_error_known_failed_run():
    task = lambda key, state, run_id, attempt=0: NS(  # noqa: E731
        task_key=key,
        run_id=run_id,
        attempt_number=attempt,
        state=NS(result_state=NS(value=state) if state else None),
    )
    run = NS(
        run_name="[dev akhilsajant] gridpulse_refresh",
        start_time=1795706820000,
        job_parameters=[
            NS(name="stream_max_age_hours", value="0.25", default="12"),
            NS(name="batch_max_age_hours", value="26", default="26"),
        ],
        state=NS(result_state=NS(value="FAILED")),
        tasks=[
            task("ingest_smard", "SUCCESS", 1),
            task("ingest_open_meteo_archive", "FAILED", 22, attempt=0),
            task("ingest_open_meteo_archive", "FAILED", 2, attempt=1),  # retry
            task("check_freshness_volume", "FAILED", 3),
            task("dbt_build", "UPSTREAM_FAILED", 4),
        ],
    )
    outputs = {
        2: NS(
            error="SystemExit: 1",
            error_trace="\x1b[31mTraceback\x1b[0m ...\nTimeoutError: read timed out",
            logs="Open-Meteo archive summary:\n  stopped_early 9\n  errors 3",
        ),
        3: NS(
            error="AssertionError: Data quality checks failed: volume silver.smard_generation",
            error_trace="x" * 5000,
        ),
    }
    w = NS(jobs=NS(get_run=lambda rid: run, get_run_output=lambda rid: outputs[rid]))
    out = t.get_run_error(w, 46149610008, max_chars=500)
    tasks = {f["task"]: f for f in out["failed_tasks"]}
    assert set(tasks) == {"ingest_open_meteo_archive", "check_freshness_volume", "dbt_build"}
    assert len(out["failed_tasks"]) == 3  # the retry is not listed twice
    om = tasks["ingest_open_meteo_archive"]
    assert "TimeoutError" in om["trace_tail"] and "\x1b" not in om["trace_tail"]
    assert "stopped_early" in om["output_tail"]  # generic error -> show the output
    assert "output_tail" not in tasks["check_freshness_volume"]
    assert "smard_generation" in tasks["check_freshness_volume"]["error"]
    assert len(tasks["check_freshness_volume"]["trace_tail"]) == 500
    assert tasks["dbt_build"]["error"] is None  # skipped because upstream failed
    assert out["start_time"].startswith("2026-11-26")
    assert out["non_default_parameters"] == ["stream_max_age_hours"]


def test_get_recent_schema_changes_detects_added_removed_retyped():
    now = [("a", "string"), ("b", "int"), ("new_col", "double")]
    old = [("a", "string"), ("b", "bigint"), ("gone", "string")]
    sql, _ = sql_with(
        (r"TIMESTAMP AS OF", old, []),
        (r"LIMIT 0", now, []),
        (r"_rescued_data", ["rescued_rows", "rows"], [["3", "1000"]]),
    )
    out = t.get_recent_schema_changes(sql, "bronze.smard_prices", days=7)
    assert out["added"] == ["new_col"] and out["removed"] == ["gone"]
    assert out["retyped"] == {"b": ["bigint", "int"]}
    assert out["rescued_rows"] == {"rescued_rows": "3", "rows": "1000"}


def test_get_recent_schema_changes_without_history():
    sql, _ = sql_with(
        (r"TIMESTAMP AS OF", [], ToolError("cannot time travel")),
        (r"LIMIT 0", [("a", "string")], []),
    )
    out = t.get_recent_schema_changes(sql, "gold.fact_price", days=99)
    assert out["compared_with_history"] is False and out["days"] == 30
    assert out["added"] == out["removed"] == [] and "rescued_rows" not in out


def test_get_quarantine_sample():
    sql, fake = sql_with(
        (r"explode\(failed_rules\)", ["rule", "rows_7d"], [["energy_in_range", "1"]]),
        (
            r"ORDER BY _quarantined_at",
            ["raw_value", "failed_rules"],
            [["{bad", "[event_id_present]"]] * 40,
        ),
    )
    out = t.get_quarantine_sample(sql, "silver.stream_quarantine", n=500)
    assert len(out["sample"]) == 20  # capped
    assert out["rule_counts_7d"][0]["rule"] == "energy_in_range"


def test_get_table_freshness_stale_and_fresh():
    stale, _ = sql_with((r"max\(", ["newest", "age_hours"], [["2026-11-25T09:30:00", "30.5"]]))
    out = t.get_table_freshness(stale, "bronze.smard_prices")
    assert out["status"] == "stale" and out["limit_hours"] == 26.0
    fresh, fake = sql_with((r"max\(", ["newest", "age_hours"], [["2026-11-28T09:30", "4.0"]]))
    out = t.get_table_freshness(fresh, "silver.stream_energy_generation")
    assert out["status"] == "fresh" and out["limit_hours"] == 12.0
    assert "_ingested_at" in fake.seen[0]


def test_every_tool_documents_itself():
    for name, fn in t.TOOLS.items():
        assert fn.__doc__ and len(fn.__doc__) > 150, name

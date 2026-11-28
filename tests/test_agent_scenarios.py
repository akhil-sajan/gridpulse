"""P6.8: the failure scenarios are valid, replay like the real tools, and score right."""

import json
from types import SimpleNamespace as NS

import pytest

from src.agent import evaluation as ev
from src.agent import ops_agent as a
from src.agent import scenarios as sc
from src.agent.tools.sql import ToolError

ALL = sc.load_all()


def test_five_scenarios_with_distinct_root_causes():
    assert len(ALL) == 5
    cats = [s["expected"]["root_cause_category"] for s in ALL]
    assert len(set(cats)) == 5
    assert set(cats) <= set(a.CATEGORIES)


@pytest.mark.parametrize("s", ALL, ids=lambda s: s["id"])
def test_scenario_replays_through_the_tool_interface(s):
    tools = sc.ScenarioTools(s).as_tools()
    assert set(tools) == {spec["name"] for spec in a.TOOL_SPECS}
    err = tools["get_run_error"](s["run"]["run_id"])
    assert err["failed_tasks"] and err["state"] == "FAILED"
    assert any(t["state"] == "FAILED" and t["error"] for t in err["failed_tasks"])
    assert err["non_default_parameters"] == []  # real failures, not a test limit
    checks = tools["get_failed_checks"]("2026-11-29T00:00:00Z")
    assert set(checks) == {"quality_checks", "dbt_tests"}
    # JSON-able, like the real tools (the agent loop serialises results)
    json.dumps([err, checks, tools["get_table_freshness"]("gold.fact_price")])


def test_wrong_run_and_bad_arguments_fail_like_the_real_tools():
    tools = sc.ScenarioTools(ALL[0]).as_tools()
    with pytest.raises(ToolError):
        tools["get_run_error"](123)
    with pytest.raises(ToolError):
        tools["get_table_freshness"]("bronze.smard_generation; DROP TABLE x")
    with pytest.raises(ToolError):
        tools["get_quarantine_sample"]("gold.fact_price")
    with pytest.raises(ToolError):
        tools["get_failed_checks"]("yesterday")


def test_healthy_defaults_and_overrides():
    stopped = next(s for s in ALL if s["id"] == "03_stopped_producer")
    tools = sc.ScenarioTools(stopped).as_tools()
    kafka = tools["get_table_freshness"]("bronze.kafka_energy_generation")
    assert kafka["status"] == "stale" and kafka["limit_hours"] == 12.0
    assert kafka["newest"] == "2026-11-27T21:56:00Z"
    assert tools["get_table_freshness"]("bronze.smard_prices")["status"] == "fresh"
    assert tools["get_quarantine_sample"]("silver.smard_quarantine")["sample"] == []
    schema = tools["get_recent_schema_changes"]("bronze.openmeteo_forecast")
    assert schema["rescued_rows"]["rescued_rows"] == 0 and schema["added"] == []
    renamed = next(s for s in ALL if s["id"] == "02_renamed_weather_field")
    schema = sc.ScenarioTools(renamed).as_tools()["get_recent_schema_changes"](
        "bronze.openmeteo_forecast"
    )
    assert schema["rescued_rows"]["rescued_rows"] > 0


def test_invalid_scenario_is_rejected(tmp_path):
    bad = dict(ALL[0], expected={**ALL[0]["expected"], "root_cause_category": "gremlins"})
    p = tmp_path / "bad.json"
    p.write_text(json.dumps(bad))
    with pytest.raises(ValueError, match="unknown category"):
        sc.load(p)


def test_agent_runs_a_scenario_end_to_end_with_a_fake_llm():
    s = next(s for s in ALL if s["id"] == "04_expired_kafka_credential")
    answer = {
        "what_failed": "refresh_pipeline",
        "likely_root_cause": "Kafka password invalid",
        "root_cause_category": "Credentials",
        "evidence": ["SaslAuthenticationException"],
        "suggested_fix": "rotate the password and update the secret",
        "severity": "high",
    }
    replies = iter(
        [
            NS(
                content=None,
                tool_calls=[
                    NS(
                        id="c1",
                        function=NS(
                            name="get_run_error",
                            arguments=json.dumps({"run_id": s["run"]["run_id"]}),
                        ),
                    )
                ],
            ),
            NS(content=json.dumps(answer), tool_calls=None),
        ]
    )
    seen = []

    def chat(messages, tools):
        seen.append(messages[-1])
        return next(replies)

    d = a.run_agent(chat, sc.ScenarioTools(s).as_tools(), s["run"]["run_id"], "gridpulse_refresh")
    assert "SaslAuthenticationException" in seen[1]["content"]
    assert d.root_cause_category == "credentials"
    assert ev.category_match(d.as_row(), s["expected"])


def test_unknown_category_becomes_unknown():
    data = a.parse_answer(json.dumps({"root_cause_category": "cosmic rays", "severity": "low"}))
    assert data["root_cause_category"] == "unknown"


def test_judge_prompt_and_parsing():
    msgs = ev.judge_messages(
        {"root_cause": "RC", "fix": "FIX"},
        {
            "what_failed": "W",
            "likely_root_cause": "L",
            "root_cause_category": "credentials",
            "evidence": ["e1", "e2"],
            "suggested_fix": "S",
            "severity": "high",
        },
    )
    text = msgs[0]["content"]
    assert "Known root cause: RC" in text and "evidence: e1; e2" in text and "{" in text
    assert ev.parse_judge('Sure: {"score": 4, "rationale": "ok"}') == (4, "ok")
    with pytest.raises(ValueError):
        ev.parse_judge('{"score": 9}')
    with pytest.raises(ValueError):
        ev.parse_judge("no idea")


def test_summary_passes_at_four_of_five():
    res = [{"category_match": i < 4, "judge_score": 4} for i in range(5)]
    out = ev.summary(res)
    assert out["root_cause_found"] == 4 and out["passed"] and out["fix_score_mean"] == 4
    res[3]["category_match"] = False
    assert not ev.summary(res)["passed"]

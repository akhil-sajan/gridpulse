"""P6.7: the ops agent loop, answer parsing and e-mail text, with a fake LLM."""

import json
from types import SimpleNamespace as NS

import pytest

from src.agent import ops_agent as a


def call(i, name, args):
    return NS(id=f"call_{i}", function=NS(name=name, arguments=json.dumps(args)))


FINAL = {
    "what_failed": "check_freshness_volume failed",
    "likely_root_cause": "the live stream limit was set to 0.25 h for a test",
    "evidence": ["bronze.kafka_energy_generation newest data 6.0 h old (limit 0.25 h)"],
    "suggested_fix": "none needed; reset stream_max_age_hours to 12",
    "severity": "LOW",
}


def scripted(*replies):
    """A fake LLM that answers with the given messages in order and records requests."""
    seen = []

    def chat(messages, tools):
        seen.append({"messages": [dict(m) for m in messages], "tools": tools})
        return replies[len(seen) - 1]

    return chat, seen


def test_agent_calls_tools_and_returns_diagnosis():
    chat, seen = scripted(
        NS(content=None, tool_calls=[call(1, "get_run_error", {"run_id": 42})]),
        NS(
            content="", tool_calls=[call(2, "get_failed_checks", {"since_ts": "2026-11-28T00:00Z"})]
        ),
        NS(content="```json\n" + json.dumps(FINAL) + "\n```", tool_calls=None),
    )
    tools = {
        "get_run_error": lambda run_id: {"failed_tasks": [{"task": "check_freshness_volume"}]},
        "get_failed_checks": lambda since_ts: {"quality_checks": [{"table_name": "bronze.x"}]},
    }
    d = a.run_agent(chat, tools, 42, "gridpulse_refresh")
    assert d.severity == "low" and "0.25" in d.likely_root_cause
    assert [c["tool"] for c in d.tool_calls] == ["get_run_error", "get_failed_checks"]
    # the tool result went back to the model with its call id
    last = seen[2]["messages"]
    assert last[-1]["role"] == "tool" and last[-1]["tool_call_id"] == "call_2"
    assert "bronze.x" in last[-1]["content"]
    assert seen[0]["messages"][0]["role"] == "system"


def test_tool_errors_go_back_to_the_model():
    chat, seen = scripted(
        NS(content=None, tool_calls=[call(1, "get_table_freshness", {"table": "bad"})]),
        NS(content=None, tool_calls=[call(2, "drop_table", {})]),
        NS(content=json.dumps(FINAL), tool_calls=None),
    )

    def freshness(table):
        raise ValueError("unknown table 'bad'")

    d = a.run_agent(chat, {"get_table_freshness": freshness}, 1, "job")
    results = [m for m in seen[2]["messages"] if m["role"] == "tool"]
    assert "unknown table" in results[0]["content"]
    assert "unknown tool 'drop_table'" in results[1]["content"]
    assert d.what_failed


def test_tool_budget_then_forced_answer():
    chat, seen = scripted(
        *[NS(content=None, tool_calls=[call(i, "get_run_error", {"run_id": 1})]) for i in range(3)],
        NS(content="not json", tool_calls=None),
        NS(content=json.dumps(FINAL), tool_calls=None),
    )
    d = a.run_agent(chat, {"get_run_error": lambda run_id: {}}, 1, "job", max_tool_calls=3)
    assert len(d.tool_calls) == 3
    assert seen[3]["tools"] == []  # budget used up: no more tools offered
    assert seen[4]["messages"][-1]["content"] == "Answer with ONLY the JSON object."


def test_gives_up_without_answer():
    chat, _ = scripted(*[NS(content="thinking...", tool_calls=None)] * 20)
    with pytest.raises(RuntimeError):
        a.run_agent(chat, {}, 1, "job", max_tool_calls=2)


def test_parse_answer_normalises():
    d = a.parse_answer('Here you go: {"what_failed": "x", "evidence": "one", "severity": "urgent"}')
    assert d["severity"] == "medium" and d["evidence"] == ["one"]
    assert d["likely_root_cause"] == "unknown"


def test_email_text():
    d = a.Diagnosis(**{**FINAL, "severity": "low"}, tool_calls=[{"tool": "get_run_error"}])
    subject, body = a.email_text(d, "gridpulse_refresh", "https://x/run/1")
    assert subject.startswith("[GridPulse LOW] gridpulse_refresh failed")
    for part in ("What failed", "Likely root cause", "Evidence", "Suggested fix", "Severity"):
        assert part in body
    assert "get_run_error" in body and "https://x/run/1" in body


def test_tool_specs_match_the_tools():
    from src.agent.tools import ops_tools

    assert {s["name"] for s in a.TOOL_SPECS} == set(ops_tools.TOOLS)

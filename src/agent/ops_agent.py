"""GridPulse's on-call agent (P6.7): turns a failed run into a diagnosis.

The LLM (a Databricks-hosted model, called through the workspace's OpenAI-compatible
endpoint) gathers evidence with the read-only tools from P6.6 and answers in a fixed
format: what failed, likely root cause, evidence, suggested fix, severity. The pure
parts (tool schemas, the agent loop, parsing, the e-mail text) are here and
unit-tested with a fake LLM; ``run_diagnosis.py`` wires them to Databricks.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from dataclasses import dataclass, field

SYSTEM_PROMPT = """\
You are the on-call data engineer for GridPulse, a Databricks lakehouse of German \
electricity data (SMARD, Open-Meteo weather, energy-charts stream, MaStR register).
The daily job runs: prepare_catalog -> ingest_smard, ingest_open_meteo_archive, \
extract_mastr -> refresh_pipeline (Lakeflow: bronze, silver, SCD2) -> checks \
(reconcile_bronze, check_kafka_bronze, check_freshness_volume, check_silver) -> \
dbt_build (gold) -> score_solar.
A run of this job failed. Find out why, using the tools. Rules:
- Gather evidence first: start with get_run_error for the run, then follow the clues \
(failed checks, freshness, quarantine, schema changes). Use at most 6 tool calls.
- You can only read. Never suggest deleting or overwriting data as a first step.
- Distinguish a code/config problem from a source problem (API down, rate limit, late \
data) and from a data-quality alarm that is working as intended.
- Normal limits: batch sources must be younger than 26 h, the live stream younger than \
12 h (job parameters batch_max_age_hours / stream_max_age_hours). get_run_error lists \
non_default_parameters: if a check failed only because a run used a stricter limit \
than the default (e.g. for a test), say that the alarm worked as intended, that the \
data is fine against the normal limit, and use severity low.
- Severity: high = data for dashboards/forecast is wrong or missing today; medium = a \
source is late or a check failed but data already loaded is fine; low = cosmetic or \
transient, the next run will likely recover on its own.
- root_cause_category, pick exactly one:
{categories}
When you are done, answer with ONLY a JSON object, no other text:
{{"what_failed": "...", "likely_root_cause": "...", "root_cause_category": "...", \
"evidence": ["...", "..."], "suggested_fix": "...", "severity": "high|medium|low"}}
"""

TOOL_SPECS = [
    {
        "name": "get_run_error",
        "description": "Failed tasks of a Databricks job run with their error message, "
        "the end of the stack trace and, for generic errors, the end of the task output.",
        "parameters": {
            "type": "object",
            "properties": {"run_id": {"type": "integer", "description": "job run id"}},
            "required": ["run_id"],
        },
    },
    {
        "name": "get_failed_checks",
        "description": "Failed freshness/volume checks and failed dbt tests since a time.",
        "parameters": {
            "type": "object",
            "properties": {
                "since_ts": {"type": "string", "description": "ISO timestamp, UTC"},
            },
            "required": ["since_ts"],
        },
    },
    {
        "name": "get_table_freshness",
        "description": "Age of the newest data in a table vs its limit (fresh/stale). "
        "Tables: bronze.smard_generation, bronze.smard_prices, bronze.openmeteo_archive, "
        "bronze.openmeteo_forecast, bronze.mastr_power_units_changes, "
        "bronze.kafka_energy_generation, silver.smard_generation, silver.smard_prices, "
        "silver.openmeteo_weather, silver.stream_energy_generation, gold.fact_generation, "
        "gold.fact_price, gold.fact_solar_forecast.",
        "parameters": {
            "type": "object",
            "properties": {"table": {"type": "string", "description": "schema.table"}},
            "required": ["table"],
        },
    },
    {
        "name": "get_quarantine_sample",
        "description": "Newest rows dropped by a silver quality rule, with the broken rules. "
        "Tables: silver.smard_quarantine, silver.openmeteo_quarantine, "
        "silver.stream_quarantine.",
        "parameters": {
            "type": "object",
            "properties": {
                "table": {"type": "string"},
                "n": {"type": "integer", "description": "rows, at most 20"},
            },
            "required": ["table"],
        },
    },
    {
        "name": "get_recent_schema_changes",
        "description": "Columns added/removed/retyped in a table over recent days, and for "
        "bronze tables the rows with unexpected fields (_rescued_data).",
        "parameters": {
            "type": "object",
            "properties": {
                "table": {"type": "string", "description": "schema.table"},
                "days": {"type": "integer"},
            },
            "required": ["table"],
        },
    },
]

KEYS = ("what_failed", "likely_root_cause", "evidence", "suggested_fix", "severity")
SEVERITIES = ("high", "medium", "low")
# P6.8: a fixed root-cause category makes a diagnosis scorable (and filterable later).
CATEGORIES = {
    "source_unavailable": "a source API is down, times out or rate-limits us",
    "bad_source_data": "a delivered file or rows have invalid values",
    "source_schema_change": "a source renamed, removed or retyped a field",
    "stale_source": "a source or producer stopped delivering; our job has no error",
    "credentials": "authentication failed: expired or changed password, token or key",
    "duplicate_data": "the same records arrived or were joined twice",
    "code_or_config": "a bug or misconfiguration in GridPulse's own code or job settings",
    "expected_alarm": "a check worked as intended, e.g. a stricter limit set for a test",
    "platform": "Databricks itself: quota, compute or an internal error",
    "unknown": "the evidence does not point to one cause",
}
SYSTEM_PROMPT = SYSTEM_PROMPT.format(
    categories="\n".join(f"  {k}: {v}" for k, v in CATEGORIES.items())
)


@dataclass
class Diagnosis:
    what_failed: str
    likely_root_cause: str
    evidence: list[str]
    suggested_fix: str
    severity: str
    root_cause_category: str = "unknown"
    tool_calls: list[dict] = field(default_factory=list)
    raw_answer: str = ""

    def as_row(self) -> dict:
        return {
            "what_failed": self.what_failed,
            "likely_root_cause": self.likely_root_cause,
            "evidence": json.dumps(self.evidence),
            "suggested_fix": self.suggested_fix,
            "severity": self.severity,
            "root_cause_category": self.root_cause_category,
            "tool_calls": json.dumps(self.tool_calls)[:20000],
        }


def openai_tools() -> list[dict]:
    return [{"type": "function", "function": spec} for spec in TOOL_SPECS]


def parse_answer(text: str) -> dict:
    """The final JSON, also when the model wraps it in ```json fences or adds a sentence."""
    text = (text or "").strip()
    match = re.search(r"\{.*\}", text, re.S)
    if not match:
        raise ValueError("no JSON object in the answer")
    data = json.loads(match.group(0))
    severity = str(data.get("severity", "")).lower()
    data["severity"] = severity if severity in SEVERITIES else "medium"
    evidence = data.get("evidence") or []
    data["evidence"] = [str(e) for e in (evidence if isinstance(evidence, list) else [evidence])]
    category = str(data.get("root_cause_category", "")).strip().lower()
    data["root_cause_category"] = category if category in CATEGORIES else "unknown"
    data = {k: data.get(k) for k in (*KEYS, "root_cause_category")}
    for key in ("what_failed", "likely_root_cause", "suggested_fix"):
        data[key] = str(data.get(key) or "unknown")
    return data


def run_agent(
    chat: Callable[[list[dict], list[dict]], object],
    tools: dict[str, Callable[..., object]],
    run_id: int,
    job_name: str,
    max_tool_calls: int = 8,
) -> Diagnosis:
    """The loop: the model asks for tools, we run them and hand back the results, until
    it answers. ``chat(messages, tools)`` returns an OpenAI-style message (``content``,
    ``tool_calls``). A tool error is returned to the model as text, not raised."""
    messages: list[dict] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {
            "role": "user",
            "content": f"Job run {run_id} of '{job_name}' failed. Diagnose it.",
        },
    ]
    calls: list[dict] = []
    for _ in range(max_tool_calls + 2):
        allow_tools = len(calls) < max_tool_calls
        msg = chat(messages, openai_tools() if allow_tools else [])
        tool_calls = getattr(msg, "tool_calls", None) or []
        if not tool_calls:
            answer = getattr(msg, "content", "") or ""
            try:
                data = parse_answer(answer)
            except (ValueError, json.JSONDecodeError):
                messages += [
                    {"role": "assistant", "content": answer},
                    {"role": "user", "content": "Answer with ONLY the JSON object."},
                ]
                continue
            return Diagnosis(**data, tool_calls=calls, raw_answer=answer)
        messages.append(
            {
                "role": "assistant",
                "content": getattr(msg, "content", None) or "",
                "tool_calls": [
                    {
                        "id": c.id,
                        "type": "function",
                        "function": {"name": c.function.name, "arguments": c.function.arguments},
                    }
                    for c in tool_calls
                ],
            }
        )
        for c in tool_calls:
            name = c.function.name
            try:
                args = json.loads(c.function.arguments or "{}")
                if name not in tools:
                    raise ValueError(f"unknown tool {name!r}")
                result = tools[name](**args)
            except Exception as exc:  # noqa: BLE001 - the model gets the error and adapts
                result = {"error": f"{type(exc).__name__}: {exc}"}
            text = json.dumps(result, default=str)[:12000]
            calls.append({"tool": name, "arguments": c.function.arguments, "chars": len(text)})
            messages.append({"role": "tool", "tool_call_id": c.id, "content": text})
    raise RuntimeError("the model did not give a final answer")


def email_text(d: Diagnosis, job_name: str, run_url: str) -> tuple[str, str]:
    subject = f"[GridPulse {d.severity.upper()}] {job_name} failed: {d.what_failed[:80]}"
    evidence = "\n".join(f"  - {e}" for e in d.evidence) or "  (none)"
    tools = ", ".join(c["tool"] for c in d.tool_calls) or "none"
    body = (
        f"What failed:\n  {d.what_failed}\n\n"
        f"Likely root cause:\n  {d.likely_root_cause}\n\n"
        f"Evidence:\n{evidence}\n\n"
        f"Suggested fix:\n  {d.suggested_fix}\n\n"
        f"Severity: {d.severity}\n\n"
        f"Run: {run_url}\n"
        f"Tools used: {tools}\n\n"
        "-- GridPulse ops agent (read-only; this is a diagnosis, not an action taken)\n"
    )
    return subject, body


def openai_chat(client, model: str, max_tokens: int = 2000):
    """``chat(messages, tools)`` for run_agent, backed by an OpenAI-compatible client."""

    def chat(messages, tool_specs):
        kwargs = {"model": model, "messages": messages, "max_tokens": max_tokens}
        if tool_specs:
            kwargs["tools"] = tool_specs
        return client.chat.completions.create(**kwargs).choices[0].message

    return chat

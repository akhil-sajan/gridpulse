"""Scoring the ops agent on the replayed failure scenarios (P6.8).

Two scores per scenario:
- root-cause category: the agent's ``root_cause_category`` equals the scenario's
  expected one (exact match, 1 or 0). This is the pass/fail criterion.
- suggested fix: an LLM judge (a different model than the agent, so it doesn't grade
  its own answers) compares the diagnosis with the expected root cause and fix and
  gives 1-5. 3 or more means the fix would set an engineer on the right track.
"""

from __future__ import annotations

import json
import re

JUDGE_PROMPT = """\
You grade the diagnosis of an on-call AI agent for a data platform.
You are given the incident's known root cause and the fix a senior engineer would apply, \
and the agent's diagnosis. Grade how good the agent's root cause and suggested fix are:
5 = same root cause, fix is correct, specific and safe;
4 = same root cause, fix is correct but vague or misses a useful step;
3 = root cause roughly right, fix would point an engineer in the right direction;
2 = root cause partly wrong or the fix would waste time;
1 = wrong root cause or a harmful fix (e.g. deleting or overwriting data first).
Answer with ONLY a JSON object: {"score": <1-5>, "rationale": "<one or two sentences>"}

Known root cause: {root_cause}
Engineer's fix: {fix}

Agent's diagnosis:
what failed: {what_failed}
root cause: {likely_root_cause}
category: {root_cause_category}
evidence: {evidence}
suggested fix: {suggested_fix}
severity: {severity}
"""
PASS_SCORE = 3
REQUIRED_PASSES = 4


def judge_messages(expected: dict, diagnosis: dict) -> list[dict]:
    values = {**diagnosis, "root_cause": expected["root_cause"], "fix": expected["fix"]}
    if isinstance(values.get("evidence"), list):
        values["evidence"] = "; ".join(values["evidence"])
    prompt = JUDGE_PROMPT
    for key, value in values.items():
        prompt = prompt.replace("{" + key + "}", str(value))
    return [{"role": "user", "content": prompt}]


def parse_judge(text: str) -> tuple[int, str]:
    match = re.search(r"\{.*\}", text or "", re.S)
    if not match:
        raise ValueError(f"judge gave no JSON: {text[:200]!r}")
    data = json.loads(match.group(0))
    score = int(data["score"])
    if not 1 <= score <= 5:
        raise ValueError(f"judge score out of range: {score}")
    return score, str(data.get("rationale", ""))


def category_match(diagnosis: dict, expected: dict) -> bool:
    return diagnosis.get("root_cause_category") == expected["root_cause_category"]


def summary(results: list[dict]) -> dict:
    """``results``: one dict per scenario with category_match (bool), judge_score (int)."""
    n = len(results)
    found = sum(r["category_match"] for r in results)
    scores = [r["judge_score"] for r in results if r.get("judge_score") is not None]
    return {
        "scenarios": n,
        "root_cause_found": found,
        "root_cause_accuracy": round(found / n, 3) if n else 0.0,
        "fix_score_mean": round(sum(scores) / len(scores), 2) if scores else None,
        "fix_good": sum(s >= PASS_SCORE for s in scores),
        "passed": found >= min(REQUIRED_PASSES, n),
    }

"""Evaluate the ops agent on the failure scenarios (P6.8). Databricks job task.

    run_evaluation.py <repo_root> <catalog> [agent_model] [judge_model]

For each scenario in tests/agent_scenarios/ the real agent (same prompt, same loop,
same hosted model as in production) investigates the replayed evidence; then both
scores are computed and logged with MLflow evaluation (experiment
/Users/<me>/gridpulse_ops_agent_eval), every agent step traced. Results are appended
to ``ops.agent_eval_results``. The task fails if fewer than 4 of 5 root causes are found.
"""

from __future__ import annotations

import json
import sys

repo_root, catalog = sys.argv[1], sys.argv[2]
AGENT_MODEL = (sys.argv[3] if len(sys.argv) > 3 else "") or "databricks-gpt-oss-120b"
JUDGE_MODEL = (sys.argv[4] if len(sys.argv) > 4 else "") or (
    "databricks-meta-llama-3-3-70b-instruct"
)
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

import mlflow  # noqa: E402
from databricks.sdk import WorkspaceClient  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from src.agent import evaluation as ev  # noqa: E402
from src.agent import ops_agent, scenarios  # noqa: E402

spark = SparkSession.builder.getOrCreate()


def main() -> None:
    w = WorkspaceClient()
    client = w.serving_endpoints.get_open_ai_client()
    me = spark.sql("SELECT current_user()").first()[0]
    mlflow.set_experiment(f"/Users/{me}/gridpulse_ops_agent_eval")
    mlflow.openai.autolog()
    agent_chat = ops_agent.openai_chat(client, AGENT_MODEL)

    def judge(expected: dict, diagnosis: dict) -> tuple[int, str]:
        for _ in range(2):
            reply = client.chat.completions.create(
                model=JUDGE_MODEL,
                messages=ev.judge_messages(expected, diagnosis),
                max_tokens=400,
                temperature=0,
            )
            try:
                return ev.parse_judge(reply.choices[0].message.content)
            except (ValueError, KeyError, json.JSONDecodeError) as exc:
                last = exc
        raise last

    # 1. The agent investigates every scenario (sequentially: no rate-limit surprises).
    rows = []
    for s in scenarios.load_all(scenarios.SCENARIO_DIR):
        tools = scenarios.ScenarioTools(s).as_tools()
        with mlflow.start_span(name=f"scenario {s['id']}") as span:
            span.set_inputs({"scenario": s["id"], "model": AGENT_MODEL})
            try:
                d = ops_agent.run_agent(agent_chat, tools, s["run"]["run_id"], "gridpulse_refresh")
                out = {**d.as_row(), "evidence": d.evidence, "error": None}
            except Exception as exc:  # noqa: BLE001 - counts as a miss, doesn't stop the eval
                out = {"root_cause_category": "none", "error": f"{type(exc).__name__}: {exc}"}
            span.set_outputs(out)
        print(f"{s['id']}: {out.get('root_cause_category')} ({out.get('severity')})")
        rows.append({"scenario": s, "outputs": out})

    # 2. Scores, once each, kept for the table and handed to MLflow evaluation.
    results = []
    for r in rows:
        s, out = r["scenario"], r["outputs"]
        match = ev.category_match(out, s["expected"])
        score, why = (None, out["error"]) if out.get("error") else judge(s["expected"], out)
        results.append(
            {"id": s["id"], "category_match": match, "judge_score": score, "judge_rationale": why}
        )
    by_id = {x["id"]: x for x in results}

    from mlflow.entities import Feedback
    from mlflow.genai.scorers import scorer

    @scorer
    def root_cause_category(inputs, outputs, expectations):
        x = by_id[inputs["scenario"]]
        return Feedback(
            value=x["category_match"],
            rationale=f"got {outputs.get('root_cause_category')}, "
            f"expected {expectations['root_cause_category']}",
        )

    @scorer
    def suggested_fix_judge(inputs, outputs, expectations):
        x = by_id[inputs["scenario"]]
        return Feedback(value=x["judge_score"], rationale=x["judge_rationale"])

    data = [
        {
            "inputs": {"scenario": r["scenario"]["id"]},
            "outputs": r["outputs"],
            "expectations": r["scenario"]["expected"],
        }
        for r in rows
    ]
    try:
        result = mlflow.genai.evaluate(
            data=data, scorers=[root_cause_category, suggested_fix_judge]
        )
        print("MLflow evaluation run:", result.run_id, result.metrics)
    except Exception as exc:  # noqa: BLE001 - the scores below are still logged
        print(f"mlflow.genai.evaluate failed ({type(exc).__name__}: {exc}); logging directly")
        with mlflow.start_run(run_name="agent_eval"):
            mlflow.log_metrics(
                {
                    k: float(v)
                    for k, v in ev.summary(results).items()
                    if isinstance(v, (int, float, bool))
                }
            )
            mlflow.log_table(
                [
                    {**x, **{"got": r["outputs"].get("root_cause_category")}}
                    for x, r in zip(results, rows, strict=True)
                ],
                "results.json",
            )

    # 3. Table + verdict.
    table_rows = []
    for x, r in zip(results, rows, strict=True):
        out = r["outputs"]
        table_rows.append(
            {
                "scenario_id": x["id"],
                "expected_category": r["scenario"]["expected"]["root_cause_category"],
                "got_category": out.get("root_cause_category"),
                "category_match": x["category_match"],
                "judge_score": x["judge_score"],
                "judge_rationale": x["judge_rationale"],
                "severity": out.get("severity"),
                "what_failed": out.get("what_failed"),
                "likely_root_cause": out.get("likely_root_cause"),
                "suggested_fix": out.get("suggested_fix"),
                "tool_calls": out.get("tool_calls"),
                "agent_model": AGENT_MODEL,
                "judge_model": JUDGE_MODEL,
            }
        )
    schema = (
        "scenario_id STRING, expected_category STRING, got_category STRING, "
        "category_match BOOLEAN, judge_score INT, judge_rationale STRING, severity STRING, "
        "what_failed STRING, likely_root_cause STRING, suggested_fix STRING, "
        "tool_calls STRING, agent_model STRING, judge_model STRING"
    )
    (
        spark.createDataFrame(table_rows, schema)
        .selectExpr("current_timestamp() AS evaluated_at", "*")
        .write.mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(f"{catalog}.ops.agent_eval_results")
    )

    total = ev.summary(results)
    print("\nscenario                       expected              got                   fix")
    for t in table_rows:
        print(
            f"{t['scenario_id']:30} {t['expected_category']:21} {str(t['got_category']):21} "
            f"{t['judge_score']}"
        )
        print(f"    root cause: {t['likely_root_cause']}")
        print(f"    fix: {t['suggested_fix']}")
        print(f"    judge: {t['judge_rationale']}")
    print("\nSUMMARY", json.dumps(total))
    assert total["passed"], f"only {total['root_cause_found']} of {total['scenarios']} found"


if __name__ == "__main__":
    main()

"""Diagnose a failed run of the daily job (P6.7). Databricks job task.

    run_diagnosis.py <repo_root> <catalog> <job_run_id> [model ...]

Runs as the last task of gridpulse_refresh with ``run_if: AT_LEAST_ONE_FAILED``:
1. the ops agent (src/agent/ops_agent.py) investigates with the read-only tools,
   traced in MLflow (experiment /Users/<me>/gridpulse_ops_agent),
2. the diagnosis is appended to ``ops.incident_reports``,
3. it is e-mailed (Gmail SMTP, credentials from the secret scope ``gridpulse``:
   ``smtp_user``, ``smtp_password``),
4. the task then exits with an error on purpose, so the job run stays FAILED and the
   normal failure e-mail is still sent.
"""

from __future__ import annotations

import base64
import smtplib
import sys
from email.message import EmailMessage

repo_root, catalog, job_run_id = sys.argv[1], sys.argv[2], int(sys.argv[3])
MODELS = [m for m in sys.argv[4:] if m] or [
    "databricks-gpt-oss-120b",
    "databricks-meta-llama-3-3-70b-instruct",
]
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

import mlflow  # noqa: E402
from databricks.sdk import WorkspaceClient  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from src.agent import ops_agent  # noqa: E402
from src.agent.tools import ops_tools as t  # noqa: E402
from src.agent.tools.sql import Sql  # noqa: E402

spark = SparkSession.builder.getOrCreate()
WAREHOUSE = "Serverless Starter Warehouse"
SCOPE = "gridpulse"


def secret(w: WorkspaceClient, key: str) -> str:
    return base64.b64decode(w.secrets.get_secret(SCOPE, key).value).decode()


def send_email(w: WorkspaceClient, subject: str, body: str) -> None:
    user = secret(w, "smtp_user")
    msg = EmailMessage()
    msg["From"], msg["To"], msg["Subject"] = user, user, subject
    msg.set_content(body)
    password = secret(w, "smtp_password")
    errors = []
    # STARTTLS on 587 first, then implicit TLS on 465 (some networks only allow one).
    for port in (587, 465):
        try:
            if port == 465:
                with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=30) as smtp:
                    smtp.login(user, password)
                    smtp.send_message(msg)
            else:
                with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as smtp:
                    smtp.starttls()
                    smtp.login(user, password)
                    smtp.send_message(msg)
            return
        except (OSError, smtplib.SMTPException) as exc:
            errors.append(f"port {port}: {type(exc).__name__}: {exc}")
    raise RuntimeError("; ".join(errors))


def main() -> int:
    w = WorkspaceClient()
    run = w.jobs.get_run(job_run_id)
    job_name, run_url = run.run_name or "gridpulse_refresh", run.run_page_url or ""
    wh = next(x.id for x in w.warehouses.list() if x.name == WAREHOUSE)
    sql = Sql.from_workspace(w, catalog, wh)
    tools = {
        "get_run_error": lambda run_id: t.get_run_error(w, run_id),
        "get_failed_checks": lambda since_ts, **kw: t.get_failed_checks(sql, since_ts, **kw),
        "get_table_freshness": lambda table: t.get_table_freshness(sql, table),
        "get_quarantine_sample": lambda table, n=10: t.get_quarantine_sample(sql, table, n),
        "get_recent_schema_changes": lambda table, days=7: t.get_recent_schema_changes(
            sql, table, days
        ),
    }

    me = spark.sql("SELECT current_user()").first()[0]
    mlflow.set_experiment(f"/Users/{me}/gridpulse_ops_agent")
    mlflow.openai.autolog()  # traces every LLM call and its tool requests
    client = w.serving_endpoints.get_open_ai_client()

    diagnosis, used_model, errors = None, None, []
    for model in MODELS:

        def chat(messages, tool_specs, model=model):
            kwargs = {"model": model, "messages": messages, "max_tokens": 2000}
            if tool_specs:
                kwargs["tools"] = tool_specs
            return client.chat.completions.create(**kwargs).choices[0].message

        try:
            with mlflow.start_span(name=f"diagnose run {job_run_id}") as span:
                span.set_inputs({"job_run_id": job_run_id, "model": model})
                diagnosis = ops_agent.run_agent(chat, tools, job_run_id, job_name)
                span.set_outputs(diagnosis.as_row())
            used_model = model
            break
        except Exception as exc:  # noqa: BLE001 - try the next model
            errors.append(f"{model}: {type(exc).__name__}: {str(exc)[:300]}")
            print(f"model {model} failed: {errors[-1]}")
    if diagnosis is None:
        diagnosis = ops_agent.Diagnosis(
            what_failed=f"run {job_run_id} failed; the agent could not diagnose it",
            likely_root_cause="no model answered: " + " | ".join(errors),
            evidence=[],
            suggested_fix="open the run page and read the failed task's error",
            severity="medium",
        )

    subject, body = ops_agent.email_text(diagnosis, job_name, run_url)
    try:
        send_email(w, subject, body)
        sent = True
    except Exception as exc:  # noqa: BLE001 - the report is still stored
        sent = False
        print(f"e-mail not sent: {type(exc).__name__}: {exc}")

    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.incident_reports (
            reported_at TIMESTAMP, job_run_id BIGINT, job_name STRING, severity STRING,
            what_failed STRING, likely_root_cause STRING, evidence STRING,
            suggested_fix STRING, model STRING, tool_calls STRING, email_sent BOOLEAN)
            COMMENT 'Diagnoses written by the GridPulse ops agent (P6.7)'"""
    )
    row = {
        **diagnosis.as_row(),
        "job_run_id": job_run_id,
        "job_name": job_name,
        "model": used_model,
        "email_sent": sent,
    }
    spark.createDataFrame([row]).selectExpr(
        "current_timestamp() AS reported_at",
        "job_run_id",
        "job_name",
        "severity",
        "what_failed",
        "likely_root_cause",
        "evidence",
        "suggested_fix",
        "model",
        "tool_calls",
        "email_sent",
    ).write.mode("append").saveAsTable(f"{catalog}.ops.incident_reports")

    print(f"{subject}\n\n{body}\nmodel: {used_model}, e-mail sent: {sent}")
    # Keep the job run FAILED (a succeeding last task would otherwise mark it successful).
    outcome = "diagnosis e-mailed" if sent else "diagnosis stored (e-mail failed)"
    raise SystemExit(f"job run {job_run_id} failed; {outcome}: {diagnosis.what_failed}")


if __name__ == "__main__":
    main()

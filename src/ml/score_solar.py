"""Daily solar forecast scoring (P6.5). Databricks job task, after dbt_build.

    score_solar.py <repo_root> <catalog>

1. loads the ``champion`` version of ``<catalog>.ml.solar_forecast``,
2. reads the day-ahead features (``ml.features_solar_forecast``: weather from the last
   forecast issued before each day), adds the recent output level, predicts MWh,
3. writes new forecasts to ``gold.fact_solar_forecast``. A day's forecast is frozen once
   the day has started; only days still ahead are refreshed,
4. fills in the actual generation for finished days and the error, and prints how
   yesterday's forecast did.
"""

from __future__ import annotations

import sys

repo_root, catalog = sys.argv[1], sys.argv[2]
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

import mlflow  # noqa: E402
import pandas as pd  # noqa: E402
from mlflow import MlflowClient  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from src.ml import solar  # noqa: E402

spark = SparkSession.builder.getOrCreate()
MODEL = f"{catalog}.ml.solar_forecast"
TABLE = f"{catalog}.gold.fact_solar_forecast"

# Daily national solar output and the capacity known before each day, for the
# recent-level feature and for the actuals. Complete days only.
DAILY_SOLAR_SQL = f"""
WITH solar AS (
    SELECT t.local_date, sum(g.mwh) AS solar_mwh, count(*) AS n
    FROM {catalog}.gold.fact_generation AS g
    JOIN {catalog}.gold.dim_time AS t USING (time_key)
    JOIN {catalog}.gold.dim_production_type AS p USING (production_type_key)
    WHERE p.series_name = 'solar' AND t.local_date >= date_sub(current_date(), 120)
    GROUP BY t.local_date
),
expected AS (
    SELECT local_date, count(*) AS n FROM {catalog}.gold.dim_time GROUP BY local_date
),
capacity AS (
    SELECT c.month_start, sum(c.installed_mw) AS mw
    FROM {catalog}.gold.fact_installed_capacity AS c
    JOIN {catalog}.gold.dim_production_type AS p USING (production_type_key)
    WHERE p.series_name = 'solar'
    GROUP BY c.month_start
)
SELECT s.local_date, s.solar_mwh, s.solar_mwh / (c.mw * 24) AS solar_capacity_factor
FROM solar AS s
JOIN expected AS e ON s.local_date = e.local_date AND s.n = e.n
JOIN capacity AS c ON c.month_start = add_months(date_trunc('MONTH', s.local_date), -1)
WHERE s.local_date < current_date()
"""


def ensure_table() -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            forecast_date DATE NOT NULL COMMENT 'German local day forecast',
            issued_at TIMESTAMP COMMENT 'Fetch time (UTC) of the weather forecast used',
            model_version STRING COMMENT 'Version of ml.solar_forecast that made it',
            forecast_capacity_factor DOUBLE,
            solar_capacity_mw DOUBLE,
            forecast_mwh DOUBLE COMMENT 'Forecast national solar generation (MWh)',
            actual_mwh DOUBLE COMMENT 'Actual generation, filled in once the day is complete',
            error_mwh DOUBLE COMMENT 'forecast - actual',
            abs_pct_error DOUBLE COMMENT '|forecast - actual| / actual x 100',
            scored_at TIMESTAMP
        )
        COMMENT 'Day-ahead solar forecasts vs actuals (P6.5). Written by the scoring task.'
        """
    )


def main() -> int:
    ensure_table()
    mlflow.set_registry_uri("databricks-uc")
    try:
        version = MlflowClient().get_model_version_by_alias(MODEL, "champion").version
    except Exception as exc:  # noqa: BLE001 - no model trained in this catalog yet
        print(f"no champion of {MODEL} yet ({type(exc).__name__}); nothing to score")
        return 0
    model = mlflow.sklearn.load_model(f"models:/{MODEL}@champion")

    feats = spark.read.table(f"{catalog}.ml.features_solar_forecast").toPandas()
    history = solar.prepare(spark.sql(DAILY_SOLAR_SQL).toPandas())
    if feats.empty:
        raise SystemExit("no day-ahead features: has the forecast job been running?")

    issued = pd.to_datetime(feats.pop("issued_at"))
    feats = feats.assign(local_date=feats.pop("forecast_date"))
    for col in feats.columns:
        if col != "local_date":
            feats[col] = pd.to_numeric(feats[col]).astype("float64")
    feats["local_date"] = pd.to_datetime(feats["local_date"])
    level = solar.recent_level(
        history.set_index("local_date")[solar.TARGET], feats["local_date"].max()
    )
    feats["cf_recent"] = feats["local_date"].map(level).to_numpy()

    mwh = solar.predict_mwh(model, feats)
    out = pd.DataFrame(
        {
            "forecast_date": feats["local_date"].dt.date,
            "issued_at": issued,
            "model_version": str(version),
            "forecast_capacity_factor": (mwh / (feats["solar_capacity_mw"] * 24)).to_numpy(),
            "solar_capacity_mw": feats["solar_capacity_mw"].to_numpy(),
            "forecast_mwh": mwh.round(1).to_numpy(),
        }
    )
    spark.createDataFrame(out).createOrReplaceTempView("new_forecasts")
    # Frozen once the day has started: past days are only inserted if missing (backfill
    # from older forecast fetches), days ahead are refreshed with the newest forecast.
    spark.sql(
        f"""
        MERGE INTO {TABLE} AS t
        USING new_forecasts AS s ON t.forecast_date = s.forecast_date
        WHEN MATCHED AND t.forecast_date >= current_date() THEN UPDATE SET
            t.issued_at = s.issued_at, t.model_version = s.model_version,
            t.forecast_capacity_factor = s.forecast_capacity_factor,
            t.solar_capacity_mw = s.solar_capacity_mw, t.forecast_mwh = s.forecast_mwh,
            t.scored_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
            forecast_date, issued_at, model_version, forecast_capacity_factor,
            solar_capacity_mw, forecast_mwh, scored_at)
        VALUES (s.forecast_date, s.issued_at, s.model_version, s.forecast_capacity_factor,
            s.solar_capacity_mw, s.forecast_mwh, current_timestamp())
        """
    )

    spark.createDataFrame(
        history[["local_date", "solar_mwh"]].assign(local_date=history["local_date"].dt.date)
    ).createOrReplaceTempView("actuals")
    spark.sql(
        f"""
        MERGE INTO {TABLE} AS t
        USING actuals AS a ON t.forecast_date = a.local_date
        WHEN MATCHED AND t.actual_mwh IS NULL THEN UPDATE SET
            t.actual_mwh = round(a.solar_mwh, 1),
            t.error_mwh = round(t.forecast_mwh - a.solar_mwh, 1),
            t.abs_pct_error = round(abs(t.forecast_mwh - a.solar_mwh) / a.solar_mwh * 100, 2)
        """
    )

    rows = spark.sql(
        f"""SELECT forecast_date, forecast_mwh, actual_mwh, abs_pct_error, model_version
            FROM {TABLE} WHERE forecast_date >= date_sub(current_date(), 3)
            ORDER BY forecast_date"""
    ).collect()
    print(f"champion: {MODEL} version {version}")
    print(f"{'day':12} {'forecast GWh':>13} {'actual GWh':>11} {'error %':>8}")
    for r in rows:
        actual = f"{r.actual_mwh / 1000:11.1f}" if r.actual_mwh is not None else f"{'-':>11}"
        err = f"{r.abs_pct_error:8.1f}" if r.abs_pct_error is not None else f"{'-':>8}"
        print(f"{r.forecast_date!s:12} {r.forecast_mwh / 1000:13.1f} {actual} {err}")
    return 0


if __name__ == "__main__":
    code = main()
    if code:
        sys.exit(code)

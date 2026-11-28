# GridPulse

**A Databricks lakehouse that turns German power-grid, market and weather data into a live dashboard, a day-ahead solar forecast and an AI on-call engineer, built like a production data platform on free tiers.**

[![CI](https://github.com/akhil-sajan/gridpulse/actions/workflows/ci.yml/badge.svg)](https://github.com/akhil-sajan/gridpulse/actions/workflows/ci.yml)
[![Deploy](https://github.com/akhil-sajan/gridpulse/actions/workflows/deploy.yml/badge.svg)](https://github.com/akhil-sajan/gridpulse/actions/workflows/deploy.yml)
![Databricks](https://img.shields.io/badge/Databricks-Lakeflow%20%7C%20Unity%20Catalog-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-003366?logo=delta&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-23%20models%20%7C%20108%20tests-FF694B?logo=dbt&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-Redpanda-231F20?logo=apachekafka&logoColor=white)
![MLflow](https://img.shields.io/badge/MLflow-3-0194E2?logo=mlflow&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-AWS-844FBA?logo=terraform&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)

Every day GridPulse:

1. **collects** electricity generation, prices and load (SMARD), weather and forecasts (Open-Meteo), the power-plant register (MaStR, via change data capture) and a live generation stream (Energy-Charts → Kafka);
2. **cleans and checks** them in a bronze → silver → gold medallion on Databricks: rows that break a quality rule go to quarantine, and freshness and volume checks run on every load;
3. **serves** a star schema built with dbt to an AI/BI dashboard, a Genie space for plain-English questions and a solar forecast model;
4. **diagnoses its own failures**: an LLM agent reads the evidence with read-only tools and e-mails what broke, why and how to fix it.

![Live grid page of the dashboard](docs/img/dashboard_live.png)

## Key numbers

| | |
|---|---|
| Data sources | 5 public sources: 3 batch APIs, 1 live stream, 1 replayed smart-meter dataset |
| Volume | ~11,200 new silver rows a day (+ ~3,500 Kafka messages); 2.8 M generation rows since 2020 |
| Stream latency | producer → bronze table **3.4 min p95** (2.9 min p50), mostly triggered-pipeline start-up |
| Quality gates | 108 dbt tests, freshness + volume checks per table, bronze ↔ landing reconciliation |
| Tests | 240 pytest tests, **77 % line coverage** of library code; CI with slim dbt builds and bundle validation |
| Solar forecast | **19.8 % MAPE** on 2025 vs 41.1 % for the same-day-last-year baseline; 14.1 % in the first live week |
| Ops agent | finds the right root cause in **4 of 5** scripted failures; diagnosis e-mail ~1 min after a failure |
| Genie benchmark | 10 / 10 questions answered correctly against reference SQL |
| Cost | Databricks Free Edition: $0. Steady state ≈ 1–2 DBU/day (~$12–25/month at list price) |

## Architecture

```mermaid
flowchart TB
  subgraph src[Sources]
    direction LR
    SMARD[SMARD<br/>generation, prices, load]
    OM[Open-Meteo<br/>weather + forecasts]
    MASTR[(MaStR register<br/>in Postgres)]
    EC[Energy-Charts<br/>live generation]
    LON[London smart meters<br/>replay]
  end
  subgraph ingest[Ingestion]
    direction LR
    BATCH[Python ingesters<br/>Databricks job]
    CDC[CDC extract]
    GHA[Producers<br/>GitHub Actions, jobs]
    KAFKA{{Kafka<br/>Redpanda}}
  end
  subgraph lake[Databricks lakehouse · Unity Catalog]
    direction LR
    LAND[/S3 landing volume<br/>Terraform/]
    BRONZE[Bronze<br/>Auto Loader, Kafka source]
    SILVER[Silver<br/>expectations, quarantine, SCD2]
    GOLD[Gold<br/>dbt star schema]
    OPS[(ops<br/>checks, dbt results,<br/>incidents)]
  end
  subgraph serve[Serving]
    direction LR
    DASH[AI/BI dashboard]
    GENIE[Genie space]
    ML[Solar forecast<br/>MLflow + UC registry]
    AGENT[Ops agent<br/>LLM + read-only tools]
  end
  SMARD --> BATCH
  OM --> BATCH
  MASTR --> CDC
  BATCH --> LAND
  CDC --> LAND
  EC --> GHA
  LON --> GHA
  GHA --> KAFKA
  LAND --> BRONZE
  KAFKA --> BRONZE
  BRONZE --> SILVER --> GOLD
  GOLD --> DASH
  GOLD --> GENIE
  GOLD --> ML --> GOLD
  SILVER -. checks .-> OPS
  GOLD -. dbt tests .-> OPS
  OPS --> AGENT -- e-mail --> YOU([on-call inbox])
```

Everything is code: Databricks Asset Bundles deploy the pipeline, jobs, dashboard and alert (dev on every merge, prod on a version tag); Terraform manages the AWS side; the Genie space is created through its API; GitHub Actions run lint, tests, a slim dbt build against `ci_*` schemas and bundle validation on every pull request.

## What the data shows

From the gold tables (`gold.agg_renewable_share_daily`, `gold.agg_negative_price_hours`), German day-ahead market DE-LU, SMARD data:

| Year | Renewable share of generation | Hours with negative prices | Avg. solar share in those hours | Lowest price (EUR/MWh) |
|---|---|---|---|---|
| 2020 | 46.3 % | 298 | 14.8 % | -83.9 |
| 2021 | 41.9 % | 139 | 21.0 % | -69.0 |
| 2022 | 46.7 % | 69 | 18.8 % | -19.0 |
| 2023 | 55.5 % | 301 | 25.9 % | -500.0 |
| 2024 | 58.5 % | 457 | 42.7 % | -135.5 |
| 2025 | 58.9 % | 588 | 50.7 % | -250.3 |
| 2026* | 60.4 % | 563 | 57.5 % | -500.0 |

\* 2026 until 21 November.

- **Negative prices have become a solar story.** In 2020 solar supplied about 15 % of generation during negative-price hours; in 2026 it is about 58 %. Negative prices moved from windy nights and holidays to sunny middays.
- **Cross-check against official figures:** the pipeline reproduces the Bundesnetzagentur's published counts of negative-price hours exactly (69 in 2022, 301 in 2023, 457 in 2024) and the 2024 minimum price of -135.45 EUR/MWh. The renewable share differs from the official 2024 value (59.0 %) by 0.5 points, because pumped storage is counted in total generation here.
- **2021 was a weak wind year**, visible as a dip in the renewable share.

From 2025 on, hours with at least one negative quarter-hour are counted (the day-ahead market moved to 15-minute prices), so 2025–2026 counts can be higher than hourly-based official figures.

### Where Germany builds solar and wind

From `gold.fact_installed_capacity` (MaStR power-plant register, export of 22 Nov 2026; units ≥ 100 kW one by one, smaller units summed), installed capacity at month end, net:

| State | Solar 2020 → Oct 2026 (GW) | Wind 2020 → Oct 2026 (GW) | Added (GW) |
|---|---|---|---|
| Bayern | 13.8 → 31.5 | 2.5 → 2.9 | +18.1 |
| Nordrhein-Westfalen | 5.5 → 14.3 | 6.1 → 10.1 | +12.9 |
| Niedersachsen | 4.3 → 10.7 | 11.5 → 14.7 | +9.6 |
| Baden-Württemberg | 6.3 → 14.8 | 1.6 → 2.3 | +9.2 |
| Brandenburg | 4.0 → 9.1 | 7.5 → 9.7 | +7.3 |
| Schleswig-Holstein | 1.7 → 4.8 | 6.8 → 10.2 | +6.5 |
| Offshore zone (North and Baltic Sea) | – | 7.6 → 11.1 | +3.5 |

- **The south builds solar, the north builds wind.** Bavaria added the most capacity of any state, almost all of it solar; its wind capacity barely moved. NRW added the most onshore wind (+4.0 GW), matching the Bundesnetzagentur's report that most new turbines in 2025 went up there.
- **Cross-check:** wind at the end of June 2026 is 80.8 GW (onshore + offshore) against 80.85 GW official. Solar is 111.9 GW against 125.4 GW official; the register's net capacity (inverter limit) is used here, while official solar figures are most likely based on gross module capacity (about 10 % higher).
- **Rooftops matter:** 54 of the 112 GW of solar come from systems below 100 kW.

## How it is built

### Streaming: latency and throughput

From `ops.stream_metrics` (Kafka on Redpanda Serverless, measured 24 Nov 2026, pipeline started right after sending):

| Measure | p50 | p95 |
|---|---|---|
| Producer → broker (Redpanda, `LogAppendTime`) | 0.05 s | 0.05 s |
| Producer → bronze table (end to end) | 2.9 min | 3.4 min |
| Throughput (meter replay at 1 day per minute) | 36 messages/s | |

- **The transport is fast; the wait is by design.** Almost all of the ~3 minutes is waiting for the triggered pipeline and serverless start-up. Running the pipeline continuously would cut it to seconds but keep compute running all day; for a portfolio on free tiers the daily refresh is the right trade-off.
- **Source delay:** energy-charts publishes values about 2 hours after the quarter-hour they describe.
- **Replays don't double-count:** a third replay of the same day added 2,304 messages to bronze and 0 new events to silver and gold.

### Dashboard

A three-page Databricks AI/BI dashboard, kept as code (`dashboards/build_dashboard.py`) and deployed by the bundle with every merge and release.

**Live grid:** renewable share, generation and price now, stream latency, and the generation mix of the last 24 hours (live stream).

![Live grid page](docs/img/dashboard_live.png)

**Market:** prices fall as the renewable share rises; deeply negative prices only appear above ~88 % renewables, mostly on weekends and holidays. Weekday prices peak in the morning and evening; the midday solar dip is much deeper on weekends.

![Price vs renewables and daily price profile](docs/img/dashboard_market.png)

**Capacity and consumption:** installed wind and solar per state since 2020, the latest split by state, German grid load and London household load by hour.

![Installed capacity per state](docs/img/dashboard_capacity.png)

### Genie (questions in plain English)

A Genie space over the gold tables, kept as code (`genie/space.py`) and created or updated through the Genie API on every deploy. A benchmark of 10 questions (`genie/evaluate.py`, manual workflow) asks Genie each one and compares its answer with reference SQL: **10/10 correct** (28 Nov 2026), e.g. 576 negative-price hours in 2025, 28.5 GW of solar in Bavaria at the end of 2025, 63.15 TWh of solar generation in 2024.

It also knows the limits of the data: generation is national, only capacity is per state.

![Genie answering a question the data can't answer directly](docs/img/genie_bavaria.png)

### Solar forecast (ML)

A daily forecast of Germany's solar generation from the weather: scikit-learn gradient boosting on `ml.features_solar_daily`, trained on 2020–2024 and tested on 2025, tracked in MLflow and registered in Unity Catalog (`ml.solar_forecast`, alias `champion`).

| Test year 2025 (365 days) | MAE (MWh/day) | MAPE | RMSE (MWh/day) |
|---|---|---|---|
| Baseline: same day last year, scaled by capacity | 61,237 | 41.1 % | 81,501 |
| Model v1: weather + season | 46,044 | 23.3 % | 59,003 |
| **Model v2 (champion): + recent output level** | **37,486** | **19.8 %** | **48,675** |

- The model predicts the **capacity factor** (output per installed MW), so the growth of solar capacity since 2020 doesn't hide the weather effect.
- v1 over-forecast 2025 almost every summer day: less public-grid output per installed MW than in earlier years (more self-consumed rooftop power, more curtailment at negative prices). v2 adds the average capacity factor of the 28 days ending two days before the forecast day (no look-ahead), which removed most of that bias; the sunniest spring days are still forecast a little high.

![Daily solar generation 2025: forecast vs actual](docs/img/solar_forecast_2025.png)

**Daily scoring:** every morning the job builds day-ahead features from the last weather forecast issued before each day, scores them with the `champion` model into `gold.fact_solar_forecast`, and fills in the actual output once a day is complete. First week live (22–27 Nov 2026): **14.1 % MAPE**.

![Day-ahead solar forecast vs actual on the dashboard](docs/img/dashboard_solar_forecast.png)

### Ops agent: an AI on-call engineer

When the daily job fails, a last task (`run_if: AT_LEAST_ONE_FAILED`) starts an LLM agent (Databricks-hosted `gpt-oss-120b`) with five **read-only** tools: run errors, failed checks, table freshness, quarantine samples and schema changes. It writes a diagnosis to `ops.incident_reports`, and a Databricks SQL alert e-mails it within about a minute (Free Edition blocks SMTP from serverless compute). Every step is traced in MLflow.

A real e-mail, from a run that failed on purpose (stream freshness limit set to 0.25 h instead of 12 h):

> **[GridPulse] ops agent diagnosis: check_freshness_volume on bronze.kafka_energy_generation**
> severity **LOW** · root cause: *the job was run with a non-default stream_max_age_hours of 0.25 h, stricter than the default 12 h; the stream data is 1.3 h old, so it violates the custom limit* · fix: *reset stream_max_age_hours to its default (12 h)* · evidence: the run error and `get_table_freshness` (age 1.3 h, limit 12 h, fresh)

**Evaluation.** Five failures are scripted in [`tests/agent_scenarios/`](tests/agent_scenarios/) as replayable evidence, each with its expected root cause. The real agent investigates each one, and the job `gridpulse_agent_eval` scores the result with MLflow evaluation: an exact match on the root-cause category, and an LLM judge (Llama 3.3 70B, a different model than the agent) that rates the suggested fix from 1 to 5.

| Scenario | Expected cause | Agent's category | Fix (judge, 1–5) |
|---|---|---|---|
| Bad file: prices 100x too high, quarantined | bad source data | ✅ bad source data | 4 |
| Open-Meteo renames the radiation field | source schema change | ❌ bad source data | 2 |
| Stream producer stopped for 31 h | stale source | ✅ stale source | 5 |
| Kafka password expired | credentials | ✅ credentials | 5 |
| Duplicate production type doubles a join | duplicate data | ✅ duplicate data | 2 |
| **Score** | | **4 of 5** | **3.6** |

What it gets wrong is just as useful. For the renamed field it saw the null radiation values but never checked `_rescued_data`, so it blamed the data rather than the format. For the duplicates it found the right kind of error but blamed the Kafka stream instead of the reference table. The prompt was not tuned on these scenarios, so the score is an honest baseline.

### Compute usage and cost

From `ops.rpt_compute_usage_daily`, a dbt view over Databricks' system tables (`system.billing.usage`, `list_prices`, `system.lakeflow.*`). Free Edition bills nothing; the dollar figures are what the same usage would cost at **list price** on a paid plan.

**November 2026 (build month), 70.5 DBU ≈ $34 at list price:**

| Workload | DBU | List price |
|---|---|---|
| Dev daily job `gridpulse_refresh` (ingestion, checks, dbt) | 20.4 | $7.13 |
| Dev pipeline `gridpulse_medallion` (bronze, silver, SCD2) | 18.6 | $6.52 |
| SQL warehouse (dbt, CI builds, ad-hoc queries) | 20.4 | $14.27 |
| Notebooks and predictive optimization | 8.2 | $4.61 |
| Prod release runs (`v0.1.0`, `v0.1.1`) | 2.2 | $0.77 |
| Forecast job, simulators, replays | 0.7 | $0.25 |

- **Daily build days ran 10–14 DBU** (21–27 Nov: history backfills, full refreshes, many test runs and CI builds).
- **Steady state is far lower:** a normal day is one scheduled refresh (pipeline + dbt) plus eight forecast runs; 28 Nov, with that run plus one deploy run, used 2.5 DBU. So running GridPulse costs roughly **1–2 DBU per day, about 30–60 DBU (~$12–25 at list price) per month**, to be confirmed with December's data.
- **The SQL warehouse costs about twice as much per DBU as jobs compute** (~$0.70 vs ~$0.35). Slim CI (only changed models) and triggered pipelines instead of continuous ones are the main levers that keep it low.

## Data dictionary

Every table and column is described once, in the dbt YAML, and the descriptions are published in three places:
- **Unity Catalog** comments (so Genie and the Catalog Explorer show them): dbt's `persist_docs` for dbt models; the Lakeflow tables and the forecast table set them from their own code.
- **[Data dictionary](docs/data_dictionary.md)**: 26 tables, 246 columns, as one Markdown page.
- **[dbt docs site](https://akhil-sajan.github.io/gridpulse/)**: models, columns, tests, SQL and lineage, rebuilt on every dbt change.

CI fails if a column that exists in Unity Catalog has no description, or if the Markdown page is out of date.

## Data lineage (dbt)

Silver tables (green) flow through staging views into the gold star schema and the answer tables:

![dbt lineage graph](docs/img/dbt_lineage.png)

## How to run it

You need a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace, the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) and Python 3.11. AWS (S3 landing bucket), Redpanda (Kafka) and Neon (Postgres for the MaStR CDC) are optional free tiers; without them, switch the stream to file transport (`kafka_enabled: false`).

```bash
# 1. Local checks
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
ruff check . && pytest

# 2. Secrets (Databricks secret scope "gridpulse")
databricks secrets create-scope gridpulse
databricks secrets put-secret gridpulse pg_dsn            # Postgres connection string (MaStR CDC)
databricks secrets put-secret gridpulse kafka_bootstrap   # + kafka_username, kafka_password

# 3. Deploy and run (dev target: resources prefixed "[dev <you>]", schedules paused)
databricks bundle deploy -t dev
databricks bundle run bronze_refresh -t dev               # ingest → pipeline → checks → dbt → forecast
```

AWS infrastructure: see [`infra/terraform/README.md`](infra/terraform/README.md). CI/CD needs the GitHub secrets `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and `DATABRICKS_HTTP_PATH` (plus `GRIDPULSE_KAFKA_*` and `GRIDPULSE_PG_DSN` for the producers). Manual jobs (model training, agent evaluation, test runs) start from the *Run a Databricks job* workflow.

## Design decisions

The full log with the reasoning is in [`docs/decisions.md`](docs/decisions.md). The ones that shaped the project most:

- **Medallion with quarantine, not silent drops:** silver rules drop bad rows into `*_quarantine` tables with the rule they broke, so bad data is visible and countable instead of lost.
- **Triggered, not continuous, pipelines:** a ~3-minute stream latency instead of seconds, in exchange for compute that only runs when needed: the right trade-off on a free tier.
- **Volume checks per data day against a 7-day median:** a backfill loads many days at once but doesn't distort the baseline.
- **Predict the capacity factor, not MWh:** solar capacity doubled since 2020, so the model learns the weather effect, not the growth trend; a 28-day recent-level feature fixed the 2025 bias.
- **A read-only agent:** tools can only SELECT from allow-listed tables, so the agent can never make an incident worse; its e-mail is a diagnosis, not an action.
- **Free Edition limits handled, not hidden:** no SMTP from serverless → e-mail through a SQL alert; one pipeline per type → shared medallion pipeline; quotas → slim CI.

## Repository layout

```
resources/          Databricks bundle: pipeline, jobs, dashboard, alert
ingestion/          Batch ingesters and stream producers
src/                Bronze/silver pipeline code, checks, ML, ops agent and its tools
dbt/                Gold layer: staging → intermediate → marts, ml features, ops reports
dashboards/         AI/BI dashboard as code
genie/              Genie space as code + benchmark
tests/              pytest suite and the agent's failure scenarios
infra/terraform/    AWS: S3 landing bucket, IAM, budget
docs/               Design decisions, data dictionary, images
```

## Data sources and licenses

| Source | Used for | License |
|---|---|---|
| [SMARD](https://www.smard.de) – Bundesnetzagentur | Generation, load, day-ahead prices (15 min, since 2020) | CC BY 4.0, "Bundesnetzagentur \| SMARD.de" |
| [Energy-Charts](https://energy-charts.info) – Fraunhofer ISE | Live public net generation (stream) | CC BY 4.0, attribution to energy-charts.info |
| [Open-Meteo](https://open-meteo.com) | Historical weather and forecasts, one point per federal state | CC BY 4.0, "Weather data by Open-Meteo.com" (free API for non-commercial use) |
| [Marktstammdatenregister](https://www.marktstammdatenregister.de) – Bundesnetzagentur | Power plants and installed capacity | Datenlizenz Deutschland – Namensnennung – 2.0 (dl-de/by-2-0) |
| [Smart meters in London](https://www.kaggle.com/datasets/jeanmidev/smart-meters-in-london) – UK Power Networks, Low Carbon London | Household load events (replayed as a stream) | Released by UK Power Networks under CC BY; via Kaggle and the London Datastore |

All data was changed in processing (cleaned, aggregated, joined).

## What I'd do next

- **Give the agent the two missing skills** its evaluation exposed: reading `_rescued_data` samples and tracing a duplicate back through dbt lineage, then add new scenarios to measure the change (not the same five).
- **Run the stream continuously** on a paid tier and compare latency and cost with the triggered set-up.
- **Forecast hourly, not daily**, using the 15-minute weather forecasts, and add wind.
- **Data contracts at the source:** fail the ingester, not the dbt test, when a field disappears.
- **Lineage-aware alerting:** route alerts by the gold tables and dashboards a failure affects.

"""P7.2: every table and column is described, and all copies of the docs agree."""

from pathlib import Path

import yaml

from src.utils import data_dictionary as dd
from src.utils import gold_docs

TABLES = dd.load()


def test_every_table_and_column_is_described():
    assert dd.undocumented(TABLES) == []


def test_every_dbt_model_is_in_the_yaml():
    sql_models = {p.stem for p in dd.MODELS_DIR.glob("**/*.sql")}
    yaml_models = {t["name"] for t in TABLES if t["built_by"] == "dbt"}
    assert sql_models == yaml_models


def test_markdown_is_up_to_date():
    assert dd.OUTPUT.read_text(encoding="utf-8") == dd.render(TABLES), (
        "run: python -m src.utils.data_dictionary --write"
    )


def test_non_dbt_gold_tables_match_their_yaml_descriptions():
    sources = yaml.safe_load(Path(dd.MODELS_DIR / "staging" / "_sources.yml").read_text())
    [lakeflow] = [s for s in sources["sources"] if s["name"] == "lakeflow_gold"]
    documented = {
        t["name"]: {c["name"]: c["description"] for c in t.get("columns", [])}
        for t in lakeflow["tables"]
    }
    for table, cols in gold_docs.COLUMNS.items():
        assert {c: d for c, _, d in cols} == documented[table], table


def test_schema_ddl_quotes_comments():
    ddl = gold_docs.schema_ddl("dim_power_plant")
    assert ddl.startswith("unit_id STRING COMMENT ")
    assert "__START_AT TIMESTAMP" in ddl and "__END_AT TIMESTAMP" in ddl
    assert "\\'Solare Strahlungsenergie\\'" in ddl  # quotes inside a comment are escaped
    stmts = gold_docs.comment_statements(
        "c.gold.fact_solar_forecast",
        "fact_solar_forecast",
        {"forecast_date": "German local day forecast."},
    )
    assert len(stmts) == len(gold_docs.COLUMNS["fact_solar_forecast"]) - 1
    assert all(s.startswith("ALTER TABLE c.gold.fact_solar_forecast ALTER COLUMN") for s in stmts)


def test_catalog_gaps_finds_real_columns_without_description():
    manifest = {
        "nodes": {
            "model.gridpulse.fact_price": {
                "unique_id": "model.gridpulse.fact_price",
                "columns": {"time_key": {"description": "key"}, "price_eur_mwh": {}},
            }
        },
        "sources": {},
    }
    catalog = {
        "nodes": {
            "model.gridpulse.fact_price": {
                "metadata": {"schema": "gold", "name": "fact_price"},
                "columns": {"TIME_KEY": {}, "price_eur_mwh": {}, "new_col": {}},
            },
            "model.gridpulse.stg_smard_prices": {
                "metadata": {"schema": "staging", "name": "stg_smard_prices"},
                "columns": {"x": {}},
            },
        },
        "sources": {},
    }
    assert dd.catalog_gaps(manifest, catalog) == [
        "gold.fact_price.new_col",
        "gold.fact_price.price_eur_mwh",
    ]

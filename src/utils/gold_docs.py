"""Column comments for the gold tables that dbt doesn't build (P7.2).

dbt pushes its model and column descriptions into Unity Catalog (``persist_docs``). Three
gold tables are written elsewhere, so their comments are set by their own code from here:
the Lakeflow pipeline passes them as the table schema, the scoring task as COMMENT
clauses. ``tests/test_data_dictionary.py`` checks they match the descriptions in
``dbt/models/staging/_sources.yml`` (source ``lakeflow_gold``), so the docs site, the data
dictionary and the catalog say the same thing.
"""

from __future__ import annotations

# table -> [(column, type, comment)], in the table's column order
COLUMNS: dict[str, list[tuple[str, str, str]]] = {
    "dim_power_plant": [
        ("unit_id", "STRING", "MaStR unit number, unique per unit."),
        ("unit_type", "STRING", "MaStR unit type, e.g. solar, wind, biomass, storage."),
        (
            "energy_source",
            "STRING",
            "MaStR energy source (German register term, e.g. 'Solare Strahlungsenergie').",
        ),
        ("federal_state", "STRING", "Federal state as written in the register (German name)."),
        ("postcode", "STRING", "Postcode of the site."),
        ("net_capacity_kw", "DECIMAL(12,3)", "Net nominal capacity (kW)."),
        ("commissioning_date", "DATE", "Date the unit started operating."),
        ("decommissioning_date", "DATE", "Date it was finally shut down, NULL while operating."),
        (
            "status",
            "STRING",
            "Operating status in the register, e.g. In Betrieb (operating), "
            "Endgültig stillgelegt (decommissioned).",
        ),
        ("mastr_updated_at", "TIMESTAMP", "Last change date in the register itself."),
        (
            "change_source",
            "STRING",
            "mastr_export (real register) or simulator (generated change).",
        ),
        ("updated_at", "TIMESTAMP", "When this change was recorded (UTC); orders the versions."),
        ("__START_AT", "TIMESTAMP", "Start of this version's validity (SCD Type 2)."),
        ("__END_AT", "TIMESTAMP", "End of this version's validity; NULL = current version."),
    ],
    "fact_meter_consumption_30min": [
        ("window_start_utc", "TIMESTAMP", "Half-hour start (UTC)."),
        ("window_end_utc", "TIMESTAMP", "Half-hour end (UTC)."),
        (
            "total_kwh",
            "DOUBLE",
            "Consumption of all replayed London households in the half-hour (kWh).",
        ),
        ("meters", "BIGINT", "Distinct meters that reported."),
        ("readings", "BIGINT", "Readings counted after de-duplication."),
        ("_last_ingested_at", "TIMESTAMP", "Newest Kafka ingestion time among the readings (UTC)."),
    ],
    "fact_solar_forecast": [
        ("forecast_date", "DATE", "German local day forecast."),
        ("issued_at", "TIMESTAMP", "Fetch time (UTC) of the weather forecast used."),
        ("model_version", "STRING", "Version of ml.solar_forecast that made it."),
        (
            "forecast_capacity_factor",
            "DOUBLE",
            "Model output: forecast output per installed MW (0-1).",
        ),
        (
            "solar_capacity_mw",
            "DOUBLE",
            "Installed solar capacity used to turn the capacity factor into MWh (MW).",
        ),
        ("forecast_mwh", "DOUBLE", "Forecast national solar generation (MWh)."),
        ("actual_mwh", "DOUBLE", "Actual generation, filled in once the day is complete (MWh)."),
        ("error_mwh", "DOUBLE", "forecast_mwh - actual_mwh."),
        ("abs_pct_error", "DOUBLE", "|forecast - actual| / actual x 100 (%)."),
        ("scored_at", "TIMESTAMP", "When the forecast was written (UTC)."),
    ],
}


def _quote(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def schema_ddl(table: str) -> str:
    """``col TYPE COMMENT '...', ...``: the ``schema`` of a Lakeflow table."""
    return ", ".join(f"{c} {t} COMMENT {_quote(d)}" for c, t, d in COLUMNS[table])


def comment_statements(full_name: str, table: str, current: dict[str, str]) -> list[str]:
    """ALTER statements for the columns whose comment differs from ``current``."""
    return [
        f"ALTER TABLE {full_name} ALTER COLUMN {c} COMMENT {_quote(d)}"
        for c, _, d in COLUMNS[table]
        if current.get(c) != d
    ]

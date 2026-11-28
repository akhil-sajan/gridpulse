# GridPulse data dictionary

Every table and column that dbt builds or documents: 26 tables, 246 columns. Generated from the dbt YAML by `python -m src.utils.data_dictionary --write`; do not edit by hand. The same descriptions are in Unity Catalog (table and column comments, which Genie reads) and on the [dbt docs site](https://akhil-sajan.github.io/gridpulse/) with lineage and SQL.

Catalogs: `gridpulse_dev`, `gridpulse_prod`. Times are UTC unless a column says local (Europe/Berlin). Energy in MWh per interval, prices in EUR/MWh.

- **gold**: [agg_market_hourly](#agg_market_hourly), [agg_negative_price_hours](#agg_negative_price_hours), [agg_renewable_share_daily](#agg_renewable_share_daily), [dim_power_plant](#dim_power_plant), [dim_production_type](#dim_production_type), [dim_region](#dim_region), [dim_time](#dim_time), [fact_consumption](#fact_consumption), [fact_generation](#fact_generation), [fact_installed_capacity](#fact_installed_capacity), [fact_meter_consumption_30min](#fact_meter_consumption_30min), [fact_price](#fact_price), [fact_solar_forecast](#fact_solar_forecast), [fact_weather](#fact_weather)
- **ml**: [features_solar_daily](#features_solar_daily), [features_solar_forecast](#features_solar_forecast)
- **ops**: [rpt_compute_usage_daily](#rpt_compute_usage_daily)
- **staging**: [int_capacity_monthly](#int_capacity_monthly), [int_weather_national](#int_weather_national), [stg_openmeteo_weather](#stg_openmeteo_weather), [stg_power_plants](#stg_power_plants), [stg_production_types](#stg_production_types), [stg_small_units](#stg_small_units), [stg_smard_consumption](#stg_smard_consumption), [stg_smard_generation](#stg_smard_generation), [stg_smard_prices](#stg_smard_prices)

## gold

Star schema and answer tables for the dashboard, Genie and analysts.

### agg_market_hourly

One row per UTC hour with a day-ahead price (all hours): average and minimum price, generation, renewable share and grid load, with Berlin local hour and a weekend/holiday flag. Feeds the dashboard's market and load charts.

`gold.agg_market_hourly` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `hour_time_key` | time_key of the hour's first quarter-hour (joins dim_time). |  |
| `hour_utc` | Hour start (UTC). | unique, not_null |
| `hour_local` | Hour start in German local time (Europe/Berlin). |  |
| `local_date` | German local calendar day (Europe/Berlin). |  |
| `local_hour` | Hour of the day in German local time (0-23). |  |
| `is_weekend_or_holiday` | Saturday, Sunday or a nationwide public holiday. |  |
| `avg_price_eur_mwh` | Average day-ahead price DE-LU over the period (EUR/MWh). | not_null, between |
| `min_price_eur_mwh` | Lowest quarter-hour day-ahead price in the period (EUR/MWh). |  |
| `is_negative_hour` | The hour's average price is below zero. |  |
| `total_generation_mwh` | Total public net generation, all production types (MWh). |  |
| `renewable_share` | renewable_mwh / total_generation_mwh (0-1). | between |
| `grid_load_mwh` | Grid load: total consumption incl. grid losses (MWh). |  |

### agg_negative_price_hours

Business question 2. One row per UTC hour in which at least one quarter-hour had a negative day-ahead price, with what was generating and the weather at that time.

`gold.agg_negative_price_hours` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `hour_time_key` | time_key of the hour's first quarter-hour (UTC, yyyyMMddHHmm). | unique, not_null, relationships |
| `hour_utc` | Hour start (UTC). |  |
| `hour_local` | Hour start in German local time (Europe/Berlin). |  |
| `local_date` | German local calendar day (Europe/Berlin). |  |
| `local_hour` | Hour of the day in German local time (0-23). |  |
| `local_weekday_name` | Weekday name in English. |  |
| `is_weekend` | Saturday or Sunday (local time). |  |
| `is_public_holiday_de` | Nationwide German public holiday. |  |
| `avg_price_eur_mwh` | Average day-ahead price DE-LU over the period (EUR/MWh). |  |
| `min_price_eur_mwh` | Lowest price in the hour (always below 0 here). | between |
| `negative_quarter_hours` | How many of the hour's four quarter-hours had a negative price (1-4). | between |
| `total_generation_mwh` | Total public net generation, all production types (MWh). |  |
| `renewable_mwh` | Generation from renewable sources: wind, solar, biomass, hydro, other renewables (MWh). |  |
| `renewable_share` | Renewable share of generation in that hour (0-1). |  |
| `solar_mwh` | Solar generation in the hour (MWh). |  |
| `wind_mwh` | Wind generation, onshore + offshore, in the hour (MWh). |  |
| `grid_load_mwh` | Grid load: total consumption incl. grid losses (MWh). |  |
| `residual_load_mwh` | Residual load: grid load minus wind and solar generation (MWh); negative when wind and solar exceed demand. |  |
| `shortwave_radiation_w_m2` | Germany-wide solar radiation in the hour, capacity-weighted (W/m2). |  |
| `wind_speed_100m_kmh` | Germany-wide wind speed at 100 m, capacity-weighted (km/h). |  |
| `cloud_cover_pct` | Germany-wide cloud cover, capacity-weighted (%). |  |

### agg_renewable_share_daily

Business question 1. One row per German (Europe/Berlin) calendar day: generation by category, renewable share of generation and of load, daily prices and how many quarter-hours had a negative price. is_complete_day is false for days that are still filling (today) or before the data starts.

`gold.agg_renewable_share_daily` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `local_date` | German calendar date. | unique, not_null |
| `total_generation_mwh` | Total public net generation, all production types (MWh). |  |
| `renewable_mwh` | Generation from renewable sources: wind, solar, biomass, hydro, other renewables (MWh). |  |
| `wind_solar_mwh` | Generation from wind (onshore + offshore) and solar (MWh). |  |
| `fossil_mwh` | Generation from lignite, hard coal, gas and other fossil sources (MWh). |  |
| `nuclear_mwh` | Nuclear generation (MWh); zero since the last plants closed on 15 April 2023. |  |
| `storage_mwh` | Generation from pumped storage (MWh). |  |
| `renewable_share` | Renewable generation divided by total generation (0-1). | between |
| `wind_solar_share` | wind_solar_mwh / total_generation_mwh (0-1). |  |
| `grid_load_mwh` | Grid load: total consumption incl. grid losses (MWh). |  |
| `residual_load_mwh` | Residual load: grid load minus wind and solar generation (MWh); negative when wind and solar exceed demand. |  |
| `renewable_share_of_load` | Renewable generation divided by grid load. Can exceed 1 when Germany produces more renewable power than it consumes (the rest is exported or stored). | between |
| `avg_price_eur_mwh` | Average day-ahead price DE-LU over the period (EUR/MWh). |  |
| `min_price_eur_mwh` | Lowest quarter-hour day-ahead price in the period (EUR/MWh). |  |
| `max_price_eur_mwh` | Highest quarter-hour day-ahead price in the period (EUR/MWh). |  |
| `negative_price_quarter_hours` | Number of quarter-hours that day with a day-ahead price below 0 EUR/MWh. |  |
| `generation_quarter_hours` | Quarter-hours with generation data. |  |
| `expected_quarter_hours` | Quarter-hours the local day has: 96, or 92 / 100 on DST change days. |  |
| `is_complete_day` | True when generation exists for every quarter-hour of the local day (92, 96 or 100). | not_null |

### dim_power_plant

MaStR power plants >= 100 kW, one row per version (SCD Type 2, AUTO CDC). __END_AT IS NULL marks the current version.

`gold.dim_power_plant` · built by Lakeflow pipeline / job

| Column | Description | Tests |
|---|---|---|
| `unit_id` | MaStR unit number, unique per unit. |  |
| `unit_type` | MaStR unit type, e.g. solar, wind, biomass, storage. |  |
| `energy_source` | MaStR energy source (German register term, e.g. 'Solare Strahlungsenergie'). |  |
| `federal_state` | Federal state as written in the register (German name). |  |
| `postcode` | Postcode of the site. |  |
| `net_capacity_kw` | Net nominal capacity (kW). |  |
| `commissioning_date` | Date the unit started operating. |  |
| `decommissioning_date` | Date it was finally shut down, NULL while operating. |  |
| `status` | Operating status in the register, e.g. In Betrieb (operating), Endgültig stillgelegt (decommissioned). |  |
| `mastr_updated_at` | Last change date in the register itself. |  |
| `change_source` | mastr_export (real register) or simulator (generated change). |  |
| `updated_at` | When this change was recorded (UTC); orders the versions. |  |
| `__START_AT` | Start of this version's validity (SCD Type 2). |  |
| `__END_AT` | End of this version's validity; NULL = current version. |  |

### dim_production_type

Power sources as SMARD reports them, with category and flags.

`gold.dim_production_type` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `production_type_key` | Surrogate key (hash of series_name). | unique, not_null |
| `series_name` | SMARD production type / series, e.g. solar, wind_onshore, lignite (snake_case). | unique, not_null |
| `name_en` | English display name, e.g. Wind onshore. |  |
| `name_de` | German display name as on SMARD, e.g. Wind an Land. |  |
| `category` | renewable, fossil, nuclear or storage. | not_null, accepted_values |
| `is_renewable` | Counts towards the renewable share. | not_null |
| `is_weather_dependent` | Wind or solar: output follows the weather. |  |
| `smard_filter_id` | SMARD's numeric filter id for the series (used in the download URL). |  |

### dim_region

The 16 German federal states (one weather point each), Germany as a whole ('de') and the offshore zone in the North and Baltic Seas ('de_awz', no weather point).

`gold.dim_region` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `region_key` | Surrogate key (hash of region_code). | unique, not_null |
| `region_code` | de_<state> for states, de for Germany. | unique, not_null |
| `region_name` | German name of the state as written in the MaStR register; Deutschland for 'de'. |  |
| `weather_point` | City whose coordinates are used for the state's weather (Open-Meteo). |  |
| `latitude` | Latitude of the weather point (NULL for 'de' and the offshore zone). |  |
| `longitude` | Longitude of the weather point. |  |
| `is_national` | True for Germany as a whole ('de'). |  |

### dim_time

One row per 15-minute interval. Keys are UTC; German local attributes come from Europe/Berlin, so local days have 92, 96 or 100 quarter-hours.

`gold.dim_time` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `time_key` | UTC interval start as yyyyMMddHHmm. | unique, not_null |
| `ts_utc` | Interval start in UTC. | unique, not_null |
| `ts_local` | Interval start in German local time (Europe/Berlin), no time zone. |  |
| `local_date` | German calendar date of the interval. |  |
| `local_year` | Year in German local time. |  |
| `local_quarter` | Calendar quarter (1-4), local time. |  |
| `local_month` | Month (1-12), local time. |  |
| `local_month_name` | Month name in English, e.g. November. |  |
| `local_day` | Day of the month (1-31), local time. |  |
| `local_hour` | Hour of the day in German local time (0-23). |  |
| `local_minute` | Minute of the hour (0, 15, 30, 45). |  |
| `local_quarter_hour_of_day` | Quarter-hour of the local day (0-95; 0-91 or 0-99 on DST change days). |  |
| `local_weekday` | 1 = Monday ... 7 = Sunday (German local time). | accepted_values |
| `local_weekday_name` | Weekday name in English, e.g. Saturday. |  |
| `is_weekend` | Saturday or Sunday (local time). |  |
| `is_public_holiday_de` | True on nationwide German public holidays. |  |
| `public_holiday_name` | English name of the holiday, NULL on other days. |  |
| `is_summer_time` | True while Germany is on summer time (UTC+2). |  |
| `is_full_hour` | True for the first quarter-hour of a UTC hour (minute 0). |  |

### fact_consumption

Grid load and residual load per 15-minute interval (MWh).

`gold.fact_consumption` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `time_key` | Quarter-hour key: UTC start as yyyyMMddHHmm (joins dim_time.time_key). | unique, not_null, relationships |
| `grid_load_mwh` | Total electricity consumption including grid losses (MWh). | between |
| `residual_load_mwh` | Grid load minus wind and solar generation (MWh); can be negative. |  |
| `_source_loaded_at` | When the newest source file behind this row was written to the landing volume (UTC); drives incremental loads. |  |

### fact_generation

Electricity generation per 15-minute interval and production type (MWh).

`gold.fact_generation` · built by dbt · table tests: unique_combination_of_columns

| Column | Description | Tests |
|---|---|---|
| `time_key` | Quarter-hour key: UTC start as yyyyMMddHHmm (joins dim_time.time_key). | not_null, relationships |
| `production_type_key` | Production type (joins dim_production_type.production_type_key). | not_null, relationships |
| `mwh` | Energy generated in the interval (MWh). | not_null, between |
| `_source_loaded_at` | When the newest source file behind this row was written to the landing volume (UTC); drives incremental loads. |  |

### fact_installed_capacity

Installed capacity (MW) at the end of each month since 2020, per region (16 states and the offshore zone) and production type, from the MaStR register. Storage units are not included (batteries and pumped hydro are not separated in the loaded fields).

`gold.fact_installed_capacity` · built by dbt · table tests: unique_combination_of_columns

| Column | Description | Tests |
|---|---|---|
| `month_key` | yyyyMM of the month; capacity is the state at month_end. | not_null |
| `month_start` | First day of the month. |  |
| `month_end` | Last day of the month: the capacity is the state at this date. |  |
| `region_key` | Region (joins dim_region.region_key). | not_null, relationships |
| `production_type_key` | Production type (joins dim_production_type.production_type_key). | not_null, relationships |
| `units` | Number of operating units (small units counted individually). |  |
| `installed_mw` | Installed net capacity at month end (MW). | not_null, between |
| `small_units_mw` | Part of installed_mw from units below 100 kW (summed, not one by one). |  |
| `simulated_mw` | Part of installed_mw from units whose current state comes from the simulator. |  |

### fact_meter_consumption_30min

Lakeflow materialized view: total consumption of the replayed London households per UTC half-hour.

`gold.fact_meter_consumption_30min` · built by Lakeflow pipeline / job

| Column | Description | Tests |
|---|---|---|
| `window_start_utc` | Half-hour start (UTC). |  |
| `window_end_utc` | Half-hour end (UTC). |  |
| `total_kwh` | Consumption of all replayed London households in the half-hour (kWh). |  |
| `meters` | Distinct meters that reported. |  |
| `readings` | Readings counted after de-duplication. |  |
| `_last_ingested_at` | Newest Kafka ingestion time among the readings (UTC). |  |

### fact_price

Day-ahead price DE-LU per 15-minute interval (EUR/MWh).

`gold.fact_price` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `time_key` | Quarter-hour key: UTC start as yyyyMMddHHmm (joins dim_time.time_key). | unique, not_null, relationships |
| `price_eur_mwh` | Day-ahead price for bidding zone DE-LU (EUR/MWh); can be negative. | not_null, between |
| `price_resolution` | quarterhour = SMARD's 15-minute price; hour = hourly price applied to all four quarter-hours. | accepted_values |
| `_source_loaded_at` | When the newest source file behind this row was written to the landing volume (UTC); drives incremental loads. |  |

### fact_solar_forecast

Day-ahead solar forecasts vs actuals, one row per forecast day; written by the score_solar task (P6.5).

`gold.fact_solar_forecast` · built by Lakeflow pipeline / job

| Column | Description | Tests |
|---|---|---|
| `forecast_date` | German local day forecast. |  |
| `issued_at` | Fetch time (UTC) of the weather forecast used. |  |
| `model_version` | Version of ml.solar_forecast that made it. |  |
| `forecast_capacity_factor` | Model output: forecast output per installed MW (0-1). |  |
| `solar_capacity_mw` | Installed solar capacity used to turn the capacity factor into MWh (MW). |  |
| `forecast_mwh` | Forecast national solar generation (MWh). |  |
| `actual_mwh` | Actual generation, filled in once the day is complete (MWh). |  |
| `error_mwh` | forecast_mwh - actual_mwh. |  |
| `abs_pct_error` | \|forecast - actual\| / actual x 100 (%). |  |
| `scored_at` | When the forecast was written (UTC). |  |

### fact_weather

Hourly weather per region: 16 state points and the Germany-wide value, weighted by installed solar (radiation, cloud cover) and onshore wind capacity (wind speed).

`gold.fact_weather` · built by dbt · table tests: unique_combination_of_columns

| Column | Description | Tests |
|---|---|---|
| `time_key` | First 15-minute time_key of the hour. | not_null, relationships |
| `region_key` | Region (joins dim_region.region_key). | not_null, relationships |
| `shortwave_radiation_w_m2` | Shortwave (solar) radiation at the surface, hourly mean (W/m2). For 'de' weighted by installed solar capacity per state. |  |
| `cloud_cover_pct` | Total cloud cover, hourly mean (%). For 'de' weighted by solar capacity. | between |
| `wind_speed_100m_kmh` | Wind speed at 100 m (hub height), hourly mean (km/h). For 'de' weighted by installed wind capacity. |  |
| `temperature_2m_c` | Air temperature at 2 m (deg C). For 'de' the plain mean of the 16 points. |  |
| `n_locations` | Number of weather points behind the value: 1 for a state, up to 16 for Germany ('de'). |  |
| `_source_loaded_at` | When the newest source file behind this row was written to the landing volume (UTC); drives incremental loads. |  |

## ml

Feature tables for the solar forecast.

### features_solar_daily

Features for the daily national solar forecast (P6.3), one row per complete German local day from 2020-01-01: capacity-weighted national weather (radiation, cloud cover, temperature), season, installed solar capacity at the end of the previous month, and the target solar_mwh (with solar_capacity_factor = solar_mwh / (capacity x 24 h)).

`ml.features_solar_daily` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `local_date` | German local day (Europe/Berlin). | unique, not_null |
| `day_of_year` | Day of the year (1-366). | not_null |
| `day_of_year_sin` | sin(2 pi day_of_year / 365.25): season as a smooth cycle (with day_of_year_cos). | not_null |
| `day_of_year_cos` | cos(2 pi day_of_year / 365.25): season as a smooth cycle (with day_of_year_sin). | not_null |
| `radiation_wh_m2` | Shortwave radiation over the day (Wh/m2), weighted by solar capacity per state. | not_null, between |
| `radiation_peak_w_m2` | Highest hourly shortwave radiation of the day (W/m2), capacity-weighted. | not_null |
| `cloud_cover_pct` | Mean cloud cover over all hours of the day (%), capacity-weighted. | not_null, between |
| `cloud_cover_daylight_pct` | Mean cloud cover over the hours with sunlight. | not_null |
| `daylight_hours` | Hours of the day with shortwave radiation > 0. | not_null |
| `temperature_c` | Mean air temperature at 2 m over the day (deg C). | not_null |
| `solar_capacity_mw` | Installed solar capacity at the end of the previous month (MW). | not_null, between |
| `solar_mwh` | Target. National solar generation that day (MWh). | not_null, between |
| `solar_capacity_factor` | solar_mwh / (solar_capacity_mw x 24 h): output per installed MW (0-1); what the model predicts. | not_null, between |

### features_solar_forecast

Day-ahead features for the solar forecast (P6.5): one row per German local day, built from the newest Open-Meteo forecast issued before that day started, with the same columns as features_solar_daily (without the target).

`ml.features_solar_forecast` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `forecast_date` | German local day to forecast. | unique, not_null |
| `issued_at` | Fetch time (UTC) of the forecast used; always before the day starts. | not_null |
| `day_of_year` | Day of the year (1-366). |  |
| `day_of_year_sin` | sin(2 pi day_of_year / 365.25): season as a smooth cycle (with day_of_year_cos). |  |
| `day_of_year_cos` | cos(2 pi day_of_year / 365.25): season as a smooth cycle (with day_of_year_sin). |  |
| `radiation_wh_m2` | Forecast shortwave radiation over the day (Wh/m2), capacity-weighted. | not_null |
| `radiation_peak_w_m2` | Forecast highest hourly shortwave radiation of the day (W/m2), capacity-weighted. |  |
| `cloud_cover_pct` | Forecast mean cloud cover over all hours of the day (%), capacity-weighted. | not_null |
| `cloud_cover_daylight_pct` | Forecast mean cloud cover over the hours with sunlight (%): matters more for solar than night-time cloud. | not_null |
| `daylight_hours` | Hours of the day with shortwave radiation > 0. |  |
| `temperature_c` | Forecast mean air temperature at 2 m over the day (deg C). | not_null |
| `solar_capacity_mw` | Installed solar capacity at the end of the month before the forecast day (MW). | not_null |

## ops

Reports about the platform itself.

### rpt_compute_usage_daily

Daily Databricks compute (DBUs) per product and workload since GridPulse started, with job and pipeline names and the list-price equivalent in USD. Free Edition does not bill; the dollar figure shows what the same usage would cost on a paid plan. environment: dev ([dev ...] resources), prod (gridpulse_*), shared (SQL warehouse, notebooks, predictive optimization).

`ops.rpt_compute_usage_daily` · built by dbt · table tests: unique_combination_of_columns

| Column | Description | Tests |
|---|---|---|
| `usage_date` | Day the compute was used (UTC). | not_null |
| `product` | Billing product, e.g. JOBS, SQL, DLT, INTERACTIVE. |  |
| `workload` | Job, pipeline or warehouse name the usage belongs to (or the product, if none). | not_null |
| `environment` | dev (resources prefixed '[dev '), prod (gridpulse_*), or shared. |  |
| `is_gridpulse_workload` | The workload belongs to GridPulse. |  |
| `dbu` | Databricks Units used. | not_null, between |
| `list_price_usd` | dbu x list price per DBU (USD): what the usage would cost on a paid plan; Free Edition bills nothing. |  |

## staging

dbt building blocks over silver: renamed, filtered, not for end users.

### int_capacity_monthly

Installed capacity at the end of each month since 2020 per state code and SMARD series name, from MaStR units (>= 100 kW one by one, smaller units as sums).

`staging.int_capacity_monthly` · built by dbt · table tests: unique_combination_of_columns

| Column | Description | Tests |
|---|---|---|
| `month_start` | First day of the month (capacity counted at month end). |  |
| `region_code` | de_<state> for a federal state, de_awz for the offshore zone, de for Germany. |  |
| `series_name` | SMARD production type / series, e.g. solar, wind_onshore, lignite (snake_case). |  |
| `units` | Operating units at month end. |  |
| `installed_mw` | Installed net capacity at month end (MW). | not_null, between |
| `small_units_mw` | Part of installed_mw that comes from units below 100 kW. |  |
| `simulated_mw` | Part whose state comes from the change simulator (MW). |  |

### int_weather_national

Germany-wide hourly weather: radiation and cloud cover weighted by solar capacity, wind speed by onshore wind capacity per state and month; temperature a plain average.

`staging.int_weather_national` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `region_code` | Always 'de' (Germany). |  |
| `ts_utc` | Hour start (UTC). | unique, not_null |
| `shortwave_radiation` | Shortwave (solar) radiation at the surface, hourly mean (W/m2). Weighted by solar capacity per state. |  |
| `cloud_cover` | Total cloud cover, hourly mean (%). Weighted by solar capacity. |  |
| `wind_speed_100m` | Wind speed at 100 m (hub height), hourly mean (km/h). Weighted by wind capacity. |  |
| `temperature_2m` | Air temperature at 2 m (deg C). Plain mean of the state points. |  |
| `n_locations` | State points with data in that hour (up to 16). | between |
| `_source_loaded_at` | When the newest source file behind this row was written to the landing volume (UTC); drives incremental loads. |  |

### stg_openmeteo_weather

Hourly weather per state location (the national value is int_weather_national).

`staging.stg_openmeteo_weather` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `region_code` | de_<state> for a federal state, de_awz for the offshore zone, de for Germany. |  |
| `ts_utc` | Hour start (UTC). |  |
| `shortwave_radiation` | Shortwave (solar) radiation at the surface, hourly mean (W/m2). |  |
| `cloud_cover` | Total cloud cover, hourly mean (%). |  |
| `wind_speed_100m` | Wind speed at 100 m (hub height), hourly mean (km/h). |  |
| `temperature_2m` | Air temperature at 2 m (deg C). |  |
| `n_locations` | Always 1 (one point per state). |  |
| `_source_loaded_at` | When the newest source file behind this row was written to the landing volume (UTC); drives incremental loads. |  |

### stg_power_plants

Current version of each MaStR unit >= 100 kW with region and production type.

`staging.stg_power_plants` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `unit_id` | MaStR unit number (EinheitMastrNummer), unique per unit; simulated units start with SIM. | unique, not_null |
| `unit_type` | MaStR unit type, e.g. solar, wind, biomass, storage. |  |
| `energy_source` | MaStR energy source (German register term, e.g. 'Solare Strahlungsenergie'). |  |
| `federal_state` | Federal state as written in the register (German name). |  |
| `region_code` | NULL when the register gives no state: units abroad that feed the German grid (e.g. pumped storage and river plants in Austria and Luxembourg). The test warns only about state names that are filled in but match no region. | not_null |
| `series_name` | NULL for units deliberately not mapped (storage) or unknown sources. | not_null |
| `status` | Operating status in the register, e.g. In Betrieb (operating), Endgültig stillgelegt (decommissioned). |  |
| `net_capacity_kw` | Net nominal capacity (kW). |  |
| `commissioning_date` | Date the unit started operating. |  |
| `decommissioning_date` | Date it was finally shut down, NULL while operating. |  |
| `change_source` | mastr_export (real register) or simulator (generated change). |  |
| `updated_at` | When this version of the unit was recorded (UTC). |  |

### stg_production_types

Generation series with category and flags.

`staging.stg_production_types` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `series_name` | SMARD production type / series, e.g. solar, wind_onshore, lignite (snake_case). |  |
| `smard_filter_id` | SMARD's numeric filter id. |  |
| `name_en` | English display name. |  |
| `name_de` | German display name. |  |
| `category` | renewable, fossil, nuclear or storage. |  |
| `is_renewable` | Counts towards the renewable share. |  |
| `is_weather_dependent` | Wind or solar. |  |

### stg_small_units

Sums of MaStR units below 100 kW per cohort, with region and production type.

`staging.stg_small_units` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `unit_type` | MaStR unit type, e.g. solar, wind, biomass, storage. |  |
| `energy_source` | MaStR energy source (German register term, e.g. 'Solare Strahlungsenergie'). |  |
| `federal_state` | Federal state as written in the register (German name). |  |
| `region_code` | de_<state> for a federal state, de_awz for the offshore zone, de for Germany. | not_null |
| `series_name` | SMARD production type the units count towards. | not_null |
| `status` | Operating status in the register, e.g. In Betrieb (operating), Endgültig stillgelegt (decommissioned). |  |
| `commissioning_month` | Month the units started operating. |  |
| `decommissioning_month` | Month they were shut down, NULL while operating. |  |
| `units` | Number of units < 100 kW in the group. |  |
| `net_capacity_kw` | Their summed net capacity (kW). |  |
| `export_date` | Date of the register export. |  |

### stg_smard_consumption

SMARD grid load and residual load, 15-minute values, MWh per interval.

`staging.stg_smard_consumption` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `series_name` | grid_load or residual_load. |  |
| `ts_utc` | Start of the interval (UTC). |  |
| `ts_local` | Start of the interval in German local time (Europe/Berlin). |  |
| `local_date` | German local calendar day (Europe/Berlin). |  |
| `mwh` | Load in the 15-minute interval (MWh). |  |
| `_source_loaded_at` | When the newest source file behind this row was written to the landing volume (UTC); drives incremental loads. |  |

### stg_smard_generation

SMARD generation, 15-minute values only, MWh per interval.

`staging.stg_smard_generation` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `series_name` | SMARD production type / series, e.g. solar, wind_onshore, lignite (snake_case). |  |
| `ts_utc` | Start of the interval (UTC). |  |
| `ts_local` | Start of the interval in German local time (Europe/Berlin). |  |
| `local_date` | German local calendar day (Europe/Berlin). |  |
| `mwh` | Energy generated in the 15-minute interval (MWh). |  |
| `_source_loaded_at` | When the newest source file behind this row was written to the landing volume (UTC); drives incremental loads. |  |

### stg_smard_prices

Day-ahead prices for the DE-LU bidding zone in both published resolutions.

`staging.stg_smard_prices` · built by dbt

| Column | Description | Tests |
|---|---|---|
| `resolution` | quarterhour (SMARD's 15-minute price) or hour (hourly price). |  |
| `ts_utc` | Start of the interval (UTC). |  |
| `price_eur_mwh` | Day-ahead price DE-LU (EUR/MWh). |  |
| `_source_loaded_at` | When the newest source file behind this row was written to the landing volume (UTC); drives incremental loads. |  |

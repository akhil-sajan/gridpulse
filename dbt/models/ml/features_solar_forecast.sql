-- Grain: one row per German local day with a day-ahead weather forecast (P6.5): the same
-- weather and season features as features_solar_daily, built from the Open-Meteo
-- FORECAST that was issued last before the day started (Berlin midnight). That is the
-- information a real day-ahead forecast has; later fetches of the same day are ignored.
WITH forecast AS (
    SELECT
        f.location_code AS region_code,
        f.fetched_at,
        f.ts_utc,
        f.shortwave_radiation,
        f.cloud_cover,
        f.temperature_2m,
        to_date(from_utc_timestamp(f.ts_utc, 'Europe/Berlin')) AS forecast_date
    FROM {{ source('silver', 'openmeteo_forecast') }} AS f
),

issue AS (
    SELECT
        forecast_date,
        max(fetched_at) AS fetched_at
    FROM forecast
    WHERE fetched_at < to_utc_timestamp(cast(forecast_date AS TIMESTAMP), 'Europe/Berlin')
    GROUP BY forecast_date
),

weights AS (
    SELECT
        month_start,
        region_code,
        sum(installed_mw) AS solar_mw
    FROM {{ ref('int_capacity_monthly') }}
    WHERE series_name = 'solar'
    GROUP BY 1, 2
),

-- Germany-wide hourly values, weighted by solar capacity per state like the training
-- data (int_weather_national); temperature is a plain average.
national_hourly AS (
    SELECT
        f.forecast_date,
        f.fetched_at,
        f.ts_utc,
        sum(f.shortwave_radiation * coalesce(w.solar_mw, 0))
        / nullif(sum(coalesce(w.solar_mw, 0)), 0) AS radiation,
        sum(f.cloud_cover * coalesce(w.solar_mw, 0))
        / nullif(sum(coalesce(w.solar_mw, 0)), 0) AS cloud_cover,
        avg(f.temperature_2m) AS temperature
    FROM forecast AS f
    INNER JOIN issue AS i ON f.forecast_date = i.forecast_date AND f.fetched_at = i.fetched_at
    -- Weights from the month before the forecast day, like solar_capacity_mw below: a
    -- day-ahead forecast only knows last month's capacity, and the current month has no
    -- capacity row yet (on 1 Dec every hour had no weight and the features were NULL).
    LEFT JOIN weights AS w
        ON
            f.region_code = w.region_code
            AND w.month_start = add_months(cast(date_trunc('MM', f.forecast_date) AS DATE), -1)
    GROUP BY 1, 2, 3
),

daily AS (
    SELECT
        forecast_date,
        fetched_at,
        count(*) AS weather_hours,
        round(sum(radiation), 1) AS radiation_wh_m2,
        round(max(radiation), 1) AS radiation_peak_w_m2,
        round(avg(cloud_cover), 1) AS cloud_cover_pct,
        round(avg(CASE WHEN radiation > 0 THEN cloud_cover END), 1) AS cloud_cover_daylight_pct,
        count_if(radiation > 0) AS daylight_hours,
        round(avg(temperature), 1) AS temperature_c
    FROM national_hourly
    GROUP BY 1, 2
),

capacity AS (
    SELECT
        month_start,
        sum(solar_mw) AS solar_capacity_mw
    FROM weights
    GROUP BY month_start
)

SELECT
    d.forecast_date,
    d.fetched_at AS issued_at,
    dayofyear(d.forecast_date) AS day_of_year,
    round(sin(2 * pi() * dayofyear(d.forecast_date) / 365.25), 4) AS day_of_year_sin,
    round(cos(2 * pi() * dayofyear(d.forecast_date) / 365.25), 4) AS day_of_year_cos,
    d.radiation_wh_m2,
    d.radiation_peak_w_m2,
    d.cloud_cover_pct,
    d.cloud_cover_daylight_pct,
    d.daylight_hours,
    d.temperature_c,
    -- capacity known before the day: end of the previous month, as in training
    round(c.solar_capacity_mw, 1) AS solar_capacity_mw
FROM daily AS d
INNER JOIN capacity AS c
    ON c.month_start = add_months(date_trunc('MONTH', d.forecast_date), -1)
WHERE d.weather_hours >= 23

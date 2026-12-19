BEGIN;

CREATE TEMP TABLE tmp_affected_days ON COMMIT DROP AS
WITH wm AS (
    SELECT COALESCE(
        (SELECT last_source_updated_at FROM etl_meta.mart_watermarks WHERE mart_name = 'daily_weather_summary'),
        '1970-01-01 00:00:00'::timestamp
    ) AS last_ts
)
SELECT DISTINCT
    o.city,
    o.measured_at::date AS obs_date
FROM ods.ods_weather_hourly o
CROSS JOIN wm
WHERE o.updated_at > wm.last_ts;

DELETE FROM dm.daily_weather_summary m
USING tmp_affected_days a
WHERE m.city = a.city
  AND m.obs_date = a.obs_date;

WITH enriched AS (
    SELECT
        o.city,
        o.measured_at::date AS obs_date,
        o.temperature_c,
        o.relative_humidity_pct,
        o.precipitation_mm,
        o.wind_speed_kmh,
        o.surface_pressure_hpa,
        o.weather_category,
        COALESCE(d.dominant_regime, 'unknown') AS scd2_regime,
        COALESCE(d.avg_pressure_hpa, 0.0) AS scd2_ref_pressure_hpa
    FROM ods.ods_weather_hourly o
    JOIN tmp_affected_days a
      ON o.city = a.city
     AND o.measured_at::date = a.obs_date
    LEFT JOIN dds.dim_city_weather_regime d
      ON o.city = d.city
     AND o.measured_at >= d.dbt_valid_from
     AND (o.measured_at < d.dbt_valid_to OR d.dbt_valid_to IS NULL)
),
daily_agg AS (
    SELECT
        city,
        obs_date,
        COUNT(*)::smallint AS hours_count,
        ROUND(AVG(temperature_c), 2) AS avg_temp_c,
        MIN(temperature_c) AS min_temp_c,
        MAX(temperature_c) AS max_temp_c,
        (MAX(temperature_c) - MIN(temperature_c)) AS temp_range_c,
        ROUND(AVG(relative_humidity_pct), 2) AS avg_humidity_pct,
        ROUND(SUM(precipitation_mm), 2) AS total_precipitation_mm,
        COUNT(*) FILTER (WHERE precipitation_mm > 0.2)::smallint AS rainy_hours,
        ROUND(100.0 * COUNT(*) FILTER (WHERE precipitation_mm > 0.2) / COUNT(*), 2) AS rainy_share_pct,
        MAX(wind_speed_kmh) AS max_wind_kmh,
        ROUND(AVG(surface_pressure_hpa), 2) AS avg_pressure_hpa,
        MODE() WITHIN GROUP (ORDER BY weather_category) AS dominant_category,
        MODE() WITHIN GROUP (ORDER BY scd2_regime) AS scd2_regime,
        ROUND(AVG(scd2_ref_pressure_hpa), 1) AS scd2_ref_pressure_hpa
    FROM enriched
    GROUP BY city, obs_date
)
INSERT INTO dm.daily_weather_summary (
    city, obs_date, hours_count, avg_temp_c, min_temp_c, max_temp_c,
    temp_range_c, avg_humidity_pct, total_precipitation_mm, rainy_hours,
    rainy_share_pct, max_wind_kmh, avg_pressure_hpa, dominant_category,
    scd2_regime, scd2_ref_pressure_hpa, mart_updated_at
)
SELECT
    city, obs_date, hours_count, avg_temp_c, min_temp_c, max_temp_c,
    temp_range_c, avg_humidity_pct, total_precipitation_mm, rainy_hours,
    rainy_share_pct, max_wind_kmh, avg_pressure_hpa, dominant_category,
    scd2_regime, scd2_ref_pressure_hpa, CURRENT_TIMESTAMP
FROM daily_agg;

INSERT INTO etl_meta.mart_watermarks (mart_name, last_source_updated_at, refreshed_at)
SELECT
    'daily_weather_summary',
    COALESCE(MAX(updated_at), '1970-01-01 00:00:00'::timestamp),
    CURRENT_TIMESTAMP
FROM ods.ods_weather_hourly
ON CONFLICT (mart_name) DO UPDATE SET
    last_source_updated_at = GREATEST(etl_meta.mart_watermarks.last_source_updated_at, EXCLUDED.last_source_updated_at),
    refreshed_at = CURRENT_TIMESTAMP;

COMMIT;

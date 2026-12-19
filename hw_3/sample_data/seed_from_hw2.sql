INSERT INTO dds.dim_city_weather_regime (
    city, dominant_regime, avg_pressure_hpa, last_observation_ts, dbt_valid_from, dbt_valid_to
)
VALUES
    ('Moscow', 'mild', 1004.0, '2024-10-02 23:00:00', '2024-10-01 00:00:00', '2024-10-03 00:00:00'),
    ('Moscow', 'rain', 1001.5, '2024-10-05 23:00:00', '2024-10-03 00:00:00', '2024-10-06 00:00:00'),
    ('Moscow', 'mild', 1008.2, '2024-10-07 23:00:00', '2024-10-06 00:00:00', NULL)
ON CONFLICT (city, dbt_valid_from) DO NOTHING;

INSERT INTO ods.ods_weather_hourly (
    city, measured_at, temperature_c, relative_humidity_pct,
    precipitation_mm, wind_speed_kmh, surface_pressure_hpa,
    weather_category, batch_id, updated_at
)
SELECT
    'Moscow' AS city,
    ts AS measured_at,
    ROUND((10.5 + 4.5 * SIN((EXTRACT(HOUR FROM ts) - 6) * PI() / 12.0) - (EXTRACT(DAY FROM ts) - 1) * 0.7)::numeric, 2) AS temperature_c,
    LEAST(98, GREATEST(45, (72 + ROUND(12 * COS(EXTRACT(HOUR FROM ts) * PI() / 12.0)))::int)) AS relative_humidity_pct,
    CASE
        WHEN EXTRACT(DAY FROM ts) IN (3, 4) AND EXTRACT(HOUR FROM ts) BETWEEN 8 AND 17 THEN 1.40
        WHEN EXTRACT(DAY FROM ts) = 5 AND EXTRACT(HOUR FROM ts) BETWEEN 14 AND 18 THEN 0.80
        ELSE 0.00
    END AS precipitation_mm,
    ROUND((8.5 + 3.0 * ABS(SIN(EXTRACT(HOUR FROM ts) * PI() / 8.0)) + CASE WHEN EXTRACT(DAY FROM ts) IN (3, 4) THEN 4.0 ELSE 0.0 END)::numeric, 2) AS wind_speed_kmh,
    ROUND((CASE
        WHEN EXTRACT(DAY FROM ts) <= 2 THEN 1004.0
        WHEN EXTRACT(DAY FROM ts) <= 5 THEN 1001.5
        ELSE 1008.2
    END + 0.4 * COS(EXTRACT(HOUR FROM ts) * PI() / 12.0))::numeric, 2) AS surface_pressure_hpa,
    CASE
        WHEN (EXTRACT(DAY FROM ts) IN (3, 4) AND EXTRACT(HOUR FROM ts) BETWEEN 8 AND 17)
          OR (EXTRACT(DAY FROM ts) = 5 AND EXTRACT(HOUR FROM ts) BETWEEN 14 AND 18) THEN 'rain'
        ELSE 'mild'
    END AS weather_category,
    CASE
        WHEN EXTRACT(DAY FROM ts) <= 2 THEN 'batch_2024_10_01_02'
        WHEN EXTRACT(DAY FROM ts) <= 4 THEN 'batch_2024_10_03_04'
        ELSE 'batch_2024_10_05_07'
    END AS batch_id,
    '2024-10-08 01:00:00'::timestamp AS updated_at
FROM generate_series(
    '2024-10-01 00:00:00'::timestamp,
    '2024-10-07 23:00:00'::timestamp,
    '1 hour'::interval
) AS ts
ON CONFLICT (city, measured_at) DO NOTHING;

WITH ranked AS (
    SELECT
        batch_id,
        source_mode,
        city,
        CAST(measured_at AS TIMESTAMP) AS measured_at,
        CAST(temperature_2m AS NUMERIC(5, 2)) AS temperature_c,
        CAST(relative_humidity_2m AS SMALLINT) AS relative_humidity_pct,
        CAST(precipitation AS NUMERIC(6, 2)) AS precipitation_mm,
        CAST(wind_speed_10m AS NUMERIC(5, 2)) AS wind_speed_kmh,
        CAST(surface_pressure AS NUMERIC(6, 2)) AS surface_pressure_hpa,
        ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY city, measured_at
            ORDER BY ingested_at DESC
        ) AS rn
    FROM {{ source('raw_weather', 'weather_raw') }}
)
SELECT
    batch_id,
    source_mode,
    city,
    measured_at,
    temperature_c,
    relative_humidity_pct,
    precipitation_mm,
    wind_speed_kmh,
    surface_pressure_hpa,
    CASE
        WHEN precipitation_mm > 0.2 AND temperature_c <= 0 THEN 'rain_or_snow'
        WHEN precipitation_mm > 0.2 THEN 'rain'
        WHEN temperature_c < 0 THEN 'freezing'
        WHEN temperature_c >= 20 THEN 'warm'
        ELSE 'mild'
    END AS weather_category,
    ingested_at
FROM ranked
WHERE rn = 1

{{
    config(
        materialized='incremental',
        unique_key=['city', 'measured_at'],
        incremental_strategy='delete+insert'
    )
}}

SELECT
    city,
    measured_at,
    temperature_c,
    relative_humidity_pct,
    precipitation_mm,
    wind_speed_kmh,
    surface_pressure_hpa,
    weather_category,
    batch_id,
    ingested_at AS updated_at
FROM {{ ref('stg_weather_dedup') }}

{% if is_incremental() %}
WHERE ingested_at >= (
    SELECT COALESCE(MAX(updated_at), '1970-01-01'::timestamp)
    FROM {{ this }}
)
{% endif %}

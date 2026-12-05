{% snapshot dim_city_weather_regime %}

{{
    config(
        target_schema='dds',
        unique_key='city',
        strategy='check',
        check_cols=['dominant_regime', 'avg_pressure_hpa'],
        invalidate_hard_deletes=True
    )
}}

WITH latest_obs AS (
    SELECT
        city,
        measured_at,
        weather_category,
        surface_pressure_hpa,
        ROW_NUMBER() OVER (PARTITION BY city ORDER BY measured_at DESC) AS rn
    FROM {{ ref('ods_weather_hourly') }}
),
city_stats AS (
    SELECT
        city,
        ROUND(AVG(surface_pressure_hpa), 1) AS avg_pressure_hpa,
        MAX(measured_at) AS last_observation_ts
    FROM {{ ref('ods_weather_hourly') }}
    GROUP BY city
)
SELECT
    l.city,
    l.weather_category AS dominant_regime,
    s.avg_pressure_hpa,
    s.last_observation_ts
FROM latest_obs l
JOIN city_stats s ON l.city = s.city
WHERE l.rn = 1

{% endsnapshot %}

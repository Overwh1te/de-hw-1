-- Тест падает (возвращает строки), если температура или влажность выходят за физические пределы
SELECT
    city,
    measured_at,
    temperature_c,
    relative_humidity_pct
FROM {{ ref('ods_weather_hourly') }}
WHERE temperature_c < -60
   OR temperature_c > 60
   OR relative_humidity_pct < 0
   OR relative_humidity_pct > 100

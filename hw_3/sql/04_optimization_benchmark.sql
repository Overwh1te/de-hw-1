CREATE TEMP TABLE bench_ods AS
SELECT
    CASE WHEN g % 2 = 0 THEN 'Moscow' ELSE 'Kazan' END AS city,
    '2021-01-01 00:00:00'::timestamp + (g || ' hours')::interval AS measured_at,
    (10 + (g % 15))::numeric(5, 2) AS temperature_c,
    CASE WHEN g % 7 = 0 THEN 1.2::numeric(6, 2) ELSE 0.0::numeric(6, 2) END AS precipitation_mm
FROM generate_series(0, 35039) AS g;

ANALYZE bench_ods;

SELECT '=== ДО ОПТИМИЗАЦИИ: Seq Scan с приведением measured_at::date ===' AS stage;
EXPLAIN (ANALYZE, BUFFERS)
SELECT city, COUNT(*), ROUND(AVG(temperature_c), 2), SUM(precipitation_mm)
FROM bench_ods
WHERE city = 'Moscow'
  AND measured_at::date = DATE '2024-10-03'
GROUP BY city;

CREATE INDEX idx_bench_ods_city_ts ON bench_ods (city, measured_at);
ANALYZE bench_ods;

SELECT '=== ПОСЛЕ ОПТИМИЗАЦИИ: Index Scan по полуоткрытому интервалу ===' AS stage;
EXPLAIN (ANALYZE, BUFFERS)
SELECT city, COUNT(*), ROUND(AVG(temperature_c), 2), SUM(precipitation_mm)
FROM bench_ods
WHERE city = 'Moscow'
  AND measured_at >= TIMESTAMP '2024-10-03 00:00:00'
  AND measured_at <  TIMESTAMP '2024-10-04 00:00:00'
GROUP BY city;

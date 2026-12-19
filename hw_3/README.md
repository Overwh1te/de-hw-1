# ДЗ-3. Аналитическая витрина погоды и BI-дашборд

## 1. Задача, потребитель и связь с ДЗ-2
- **Связь с ДЗ-2:** проект продолжает репозиторий [Overwh1te/de-hw-1](https://github.com) (`hw_2/`). Входными данными служат таблицы `ods.ods_weather_hourly` (почасовые метеонаблюдения) и `dds.dim_city_weather_regime` (историческое измерение SCD Type 2). Для автономного воспроизведения без запуска Airflow в `sample_data/seed_from_hw2.sql` сохранена воспроизводимая выборка за 7 суток (`2024-10-01` — `2024-10-07`, 168 часов по Москве).
- **Потребитель:** операционный аналитик службы доставки и эксплуатации городской инфраструктуры.
- **Ключевые вопросы:**
  1. Как меняются среднесуточная, минимальная и максимальная температура и суточный размах по дням?
  2. В какие дни выпадает наибольший объём осадков и какова доля дождливых часов (`> 0.2 мм/ч`) за выбранный период?
  3. Как фактический дневной режим соотносится с историческим режимом SCD Type 2 из слоя `dds`?

## 2. Проектирование витрины (`dm.daily_weather_summary`)
- **Гранулярность:** 1 город × 1 календарный день.
- **Первичный ключ:** `(city, obs_date)`.
- **Измерения:** `city`, `obs_date`, `dominant_category` (мода часовой категории за сутки), `scd2_regime` (исторический режим из `dds.dim_city_weather_regime` на момент измерения по интервалу `[dbt_valid_from, dbt_valid_to)`).
- **Показатели и правила расчёта:**
  - `hours_count` (`1..24`) — число почасовых наблюдений за день;
  - `avg_temp_c`, `min_temp_c`, `max_temp_c`, `temp_range_c` (`°C`);
  - `avg_humidity_pct` (`%`), `max_wind_kmh` (`км/ч`), `avg_pressure_hpa` (`гПа`), `scd2_ref_pressure_hpa` (`гПа`);
  - `total_precipitation_mm` (`мм`) — сумма часовых осадков за сутки;
  - `rainy_hours`, `rainy_share_pct` (`%`) — количество и доля часов с осадками строго больше `0.2 мм`.
- **Физическая реализация и обновление:** физическая таблица PostgreSQL 15. Выбрана таблица (а не `view`), чтобы BI-дашборд читал готовые суточные агрегаты без повторного сканирования почасовых фактов и соединений по диапазону SCD2, а также чтобы поддерживать точечный инкрементальный пересчёт затронутых дат через вотермарку `etl_meta.mart_watermarks`.

## 3. Схема пути данных

```mermaid
flowchart LR
    A[(ods.ods_weather_hourly)] --> C[sql/02_refresh_mart_incremental.sql]
    B[(dds.dim_city_weather_regime<br/>SCD Type 2)] --> C
    W[(etl_meta.mart_watermarks)] --> C
    C -->|DELETE + INSERT<br/>затронутых дат| D[(dm.daily_weather_summary)]
    D --> E[sql/03_dq_checks.sql]
    D --> F[Streamlit + Plotly BI<br/>localhost:8501]
```

## 4. Запуск с нуля

1. Перейти в папку `hw_3` и создать `.env` из шаблона:
   ```bash
   cd hw_3
   cp .env.example .env
   ```
2. Поднять PostgreSQL (автоматически создаёт схемы и загружает `sample_data/seed_from_hw2.sql`) и BI-дашборд:
   ```bash
   docker compose up -d --build
   ```
3. Построить витрину и выполнить проверки качества:
   ```bash
   docker compose exec -T postgres psql -U dwh_user -d weather_dwh < sql/02_refresh_mart_incremental.sql
   docker compose exec -T postgres psql -U dwh_user -d weather_dwh < sql/03_dq_checks.sql
   ```
4. Открыть дашборд в браузере: `http://localhost:8501` (подключается напрямую к `dm.daily_weather_summary` по переменным `POSTGRES_*`).

## 5. Подтверждения работы, повтора и сверки BI (`evidence/`)

- **Первичное построение (`evidence/01_mart_initial.txt`):** загружено `7` строк (`168` часов, сумма осадков `32.00 мм`).
- **Повтор на том же входе (`evidence/02_mart_idempotent_repeat.txt`):** обработано `0` затронутых дней (`rows_cnt = 7`, `total_hours = 168`, `total_precip_mm = 32.00`).
- **Автоматические проверки (`evidence/03_dq_checks.txt`):** проверка уникальности `(city, obs_date)`, отсутствия `NULL` и сверки сумм с `ods.ods_weather_hourly`:
  ```text
  NOTICE:  DQ PASS: rows=7, distinct_keys=7, total_hours=168, total_precip_mm=32.00
  ```
- **Сверка дашборда с SQL (`evidence/06_bi_reconciliation.txt` и скриншот ниже):** при фильтре `dominant_category = 'mild'` и периоде `2024-10-03` — `2024-10-05` и BI, и прямой SQL-запрос возвращают одинаковые значения: `3` дня, взвешенная средняя температура `8.40 °C`, сумма осадков `32.00 мм`, доля дождливых часов `34.72 %`.

Дашборд dm.daily_weather_summary с фильтром периода:
<img width="1024" height="470" alt="image" src="https://github.com/user-attachments/assets/25f8aa21-d0c0-48bd-84a5-b082d0bce605" />

## 6. Дополнительные возможности

### 6.1. Инкрементальное обновление витрины (`evidence/04_incremental_update.txt`)
В `ods.ods_weather_hourly` изменена одна запись (`2024-10-06 12:00:00`: `precipitation_mm = 5.00`, `updated_at = '2024-10-09 10:00:00'`). После повторного запуска `sql/02_refresh_mart_incremental.sql` пересчитались только сутки `2024-10-06` (`total_precipitation_mm = 5.00`, `rainy_hours = 1`, `rainy_share_pct = 4.17`, `mart_updated_at = 2026-12-19 07:46:37.193456`), у остальных 6 дат `mart_updated_at` остался `2026-12-19 07:44:55.799754`, а проверка `sql/03_dq_checks.sql` подтвердила новую сумму `37.00 мм`.

### 6.2. Обоснованная оптимизация SQL и индекса (`sql/04_optimization_benchmark.sql`, `evidence/05_optimization_explain.txt`)
На таблице `bench_ods` (`35 040` почасовых строк) сравнены планы `EXPLAIN (ANALYZE, BUFFERS)` для отбора суток `2024-10-03` по городу `Moscow`:
- **До оптимизации** (`measured_at::date = DATE '2024-10-03'` — приведение типа блокирует индекс): `Seq Scan`, отброшено `35 028` строк, прочитано `230` страниц (`local hit=230`), `Execution Time: 2.003 ms`.
- **После оптимизации** (полуоткрытый интервал `measured_at >= '2024-10-03 00:00:00' AND measured_at < '2024-10-04 00:00:00'` + составной индекс `idx_bench_ods_city_ts (city, measured_at)`): `Bitmap Index Scan` + `Bitmap Heap Scan`, прочитано `3` страницы (`local hit=1 read=2`), `Execution Time: 0.074 ms` (ускорение в **27 раз**, снижение чтения страниц в **76.7 раза**).

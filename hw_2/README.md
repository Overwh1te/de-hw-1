# ДЗ-2. Проектирование хранилища и оркестрация ETL-пайплайна в Apache Airflow

## 1. Задача и связь с ДЗ-1
- **Репозиторий ДЗ-1:** [Overwh1te/de-hw-1](https://github.com) (корень репозитория).
- **Что перенесено и улучшено в ДЗ-2 (`hw_2/`):**
  - Монолитный скрипт из Jupyter-ноутбука декомпозирован на 5 независимых задач в **Apache Airflow** (`LocalExecutor`) с настройкой повторных попыток (`retries=2`) и управлением зависимостями.
  - Вместо одной таблицы реализовано многослойное хранилище (**STG → ODS → DDS SCD2**) в PostgreSQL 15 с трансформациями и тестами на **dbt**.
  - Реализована **инкрементальная загрузка** по временной границе (`watermark`) вместо полной перезаписи и добавлены автоматические проверки качества данных (DQ).

## 2. Источник данных и гранулярность
- **Источник:** Open-Meteo Historical Weather REST API (`https://open-meteo.com`), а также режим загрузки из фиксированного JSON-файла (`sample_data/`) для воспроизводимого тестирования.
- **Гранулярность фактов (STG/ODS):** 1 час по конкретному городу (`city`, `measured_at`).
- **Гранулярность измерения (DDS SCD2):** 1 историческая версия состояния погодного режима города (`city`, `dbt_valid_from`).

## 3. Архитектура слоёв хранилища (`weather_dwh`)

```mermaid
flowchart LR
    A[Open-Meteo API /<br/>sample_data/*.json] -->|extract_to_stg<br/>фильтр > watermark| B[(STG<br/>stg.weather_raw)]
    B -->|dbt run<br/>дедупликация + типы| C[(ODS<br/>ods.ods_weather_hourly)]
    C -->|dbt test<br/>DQ-проверки| D{DQ OK?}
    D -->|Да| E[(DDS SCD2<br/>dds.dim_city_weather_regime)]
    E -->|update_watermark| F[(etl_meta.watermarks)]
    D -->|Нет| G[Task FAILED<br/>блокировка обновления]
```

| Слой | Объект в БД | Назначение | Ключи и гранулярность | Правила обновления |
| :--- | :--- | :--- | :--- | :--- |
| **Meta** | `etl_meta.watermarks` | Хранение прогресса инкрементальной загрузки (`last_loaded_ts`) | PK: `pipeline_name` | Обновляется только после успешного прохождения DQ и SCD2 |
| **STG** | `stg.weather_raw` (table) + `stg.stg_weather_dedup` (view) | Хранение сырых батчей с `batch_id`, очистка дублей и приведение типов | `UNIQUE(batch_id, city, measured_at)`, гранулярность: 1 час на город | Накопление батчей (`append` + `ON CONFLICT DO UPDATE` по пакету) |
| **ODS** | `ods.ods_weather_hourly` (table) | Очищенные, типизированные и категоризированные почасовые наблюдения | `unique_key: ('city', 'measured_at')`, гранулярность: 1 час на город | Инкрементальный `delete+insert` в dbt по `ingested_at >= max(updated_at)` |
| **DDS (SCD2)** | `dds.dim_city_weather_regime` (snapshot) | История изменений погодного режима и среднего давления по городу | `unique_key: 'city'`, интервал `dbt_valid_from .. dbt_valid_to` | `dbt snapshot` (`strategy='check'`, `check_cols=('dominant_regime', 'avg_pressure_hpa')`) |

## 4. Способ загрузки и обработка изменений
- **Где реализован инкремент:** на границе `Источник -> STG` (отбор записей строго новее `last_loaded_ts` из `etl_meta.watermarks`) и на границе `STG -> ODS` (инкрементальная модель dbt по `updated_at` со стратегией `delete+insert`).
- **Обновления и опоздавшие записи:** если в источник поступили корректировки по уже загруженному часу, `delete+insert` в `ods.ods_weather_hourly` перезаписывает строку по ключу `(city, measured_at)` без создания дублей.
- **Удаления:** источник является append-only архивом метеонаблюдений (исторические часы не удаляются); в SCD2 включён параметр `invalidate_hard_deletes=True`.

## 5. DAG Apache Airflow (`weather_incremental_etl`)

Цепочка задач:
`extract_to_stg` → `dbt_run_layers` → `dbt_test_dq` → `dbt_snapshot_scd2` → `update_watermark`

| Параметр запуска (`--conf`) | Описание | Пример значения |
| :--- | :--- | :--- |
| `mode` | Режим источника (`api` или `file`) | `"api"` |
| `city` / `latitude` / `longitude` | Город и координаты | `"Moscow"`, `55.7558`, `37.6173` |
| `start_date` / `end_date` | Интервал выгрузки для API | `"2024-10-01"`, `"2024-10-02"` |
| `file_path` | Путь к JSON-файлу для режима `file` | `"/opt/airflow/sample_data/batch_valid.json"` |
| `batch_id` | Идентификатор батча в STG | `"batch_2024_10_01_02"` |

## 6. Как запустить с нуля

1. Перейти в папку `hw_2` и создать `.env` из шаблона:
   ```bash
   cd hw_2
   cp .env.example .env
   ```
2. Поднять PostgreSQL и Airflow (образ включает `dbt-core` и `dbt-postgres`):
   ```bash
   docker compose up -d --build
   ```
3. Открыть Airflow UI: `http://localhost:8081` (логин `admin`, пароль `admin`).
4. Проверить данные в слоях хранилища:
   ```bash
   docker compose exec -T postgres psql -U airflow -d weather_dwh -c "
   SELECT 'STG' AS layer, COUNT(*) FROM stg.weather_raw
   UNION ALL SELECT 'ODS', COUNT(*) FROM ods.ods_weather_hourly
   UNION ALL SELECT 'DDS_SCD2', COUNT(*) FROM dds.dim_city_weather_regime;"
   ```

## 7. Демонстрация запусков и повторной обработки (`evidence/`)

### Запуск 1: начальный пакет (`batch_2024_10_01_02`, `2024-10-01` .. `2024-10-02`)
Полный вывод сохранён в `evidence/01_after_batch1.txt`:
```text
  layer   | rows
----------+------
 STG      |   48
 ODS      |   48
 DDS_SCD2 |    1

 pipeline_name  |   last_loaded_ts    |    last_batch_id    |         updated_at
----------------+---------------------+---------------------+----------------------------
 weather_hourly | 2024-10-02 23:00:00 | batch_2024_10_01_02 | 2026-12-05 12:01:37.442273

  city  | dominant_regime | avg_pressure_hpa |       dbt_valid_from       | dbt_valid_to
--------+-----------------+------------------+----------------------------+--------------
 Moscow | mild            |           1004.0 | 2026-12-05 12:01:18.028582 |
```

### Запуск 2: инкрементальный пакет (`batch_2024_10_03_04`, `2024-10-03` .. `2024-10-04`) + SCD2
Полный вывод сохранён в `evidence/02_after_batch2_increment.txt`. Добавилось 48 новых часов (итого 96), `watermark` обновился, а в `dds.dim_city_weather_regime` старая версия закрылась (`dbt_valid_to` заполнено) и открылась новая с `avg_pressure_hpa = 1001.5`:
```text
  layer   | rows
----------+------
 STG      |   96
 ODS      |   96
 DDS_SCD2 |    2

  city  | dominant_regime | avg_pressure_hpa |       dbt_valid_from       |       dbt_valid_to
--------+-----------------+------------------+----------------------------+---------------------------
 Moscow | mild            |           1004.0 | 2026-12-05 12:01:18.028582 | 2026-12-05 12:03:42.90325
 Moscow | mild            |           1001.5 | 2026-12-05 12:03:42.90325  |
```

### Запуск 3: повторный прогон пакета `batch_2024_10_03_04`
Полный вывод сохранён в `evidence/03_after_repeat.txt`. Лишних строк и лишних версий SCD2 не создано:
```text
  layer   | rows
----------+------
 STG      |   96
 ODS      |   96
 DDS_SCD2 |    2

 total_ods | unique_keys
-----------+-------------
        96 |          96
```

## 8. Проверки качества данных (DQ) и обнаружение ошибки
Реализовано 8 автоматических тестов `dbt test` (запускаются в задаче `dbt_test_dq` с `retries=0`):
- `not_null` на обязательные поля (`city`, `measured_at`, `temperature_c`, `relative_humidity_pct`, `weather_category`);
- `unique` на составной ключ `(city, measured_at)`;
- `accepted_values` на справочник категорий погоды;
- `assert_weather_ranges` (`dbt/tests/assert_weather_ranges.sql`) — проверка физических диапазонов температуры (от -60 до +60 °C) и влажности (от 0 до 100 %).

При запуске на файле с намеренным нарушением (`sample_data/batch_bad_dq.json`, температура `+999.0 °C` и влажность `-15%`) задача `dbt_test_dq` завершилась со статусом `failed` и остановила обновление SCD2 и `watermark` (`evidence/04_dq_failed_states.txt`, `evidence/04_dq_failed_log.txt`):
```text
Failure in test assert_weather_ranges (tests/assert_weather_ranges.sql)
  Got 1 result, configured to fail if != 0
Done. PASS=7 WARN=0 ERROR=1 SKIP=0 TOTAL=8
```

# ДЗ-1. ETL-пайплайн: историческая погода из Open-Meteo REST API в PostgreSQL

## 1. Источник данных
- **Название и тип:** Open-Meteo Historical Weather API (публичный REST API, формат ответа — JSON).
- **Endpoint:** `https://open-meteo.com`
- **Пример запроса:**
  `GET https://open-meteo.com?latitude=55.7558&longitude=37.6173&start_date=2024-09-01&end_date=2024-09-02&hourly=temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,surface_pressure&timezone=Europe/Moscow`
- **Пример ответа API:**
  ```json
  {
    "latitude": 55.78,
    "longitude": 37.58,
    "hourly": {
      "time": ["2024-09-01T00:00", "2024-09-01T01:00"],
      "temperature_2m": [17.4, 16.9],
      "relative_humidity_2m":,
      "precipitation": [0.0, 0.0],
      "wind_speed_10m": [9.2, 8.9],
      "surface_pressure": [1007.4, 1007.5]
    }
  }
  ```
- **Объём данных:** 1 464 почасовые записи (61 день × 24 часа за период `2024-09-01` — `2024-10-31` для Москвы).
- **Обоснование выбора:** API не требует регистрации и ключей авторизации, стабильно отвечает без жёстких rate-лимитов и позволяет реализовать постраничную выгрузку по временным окнам (15 дней на запрос).

## 2. Схема данных источника

| Поле в JSON (`hourly.*`) | Тип | Описание | Пример |
| :--- | :--- | :--- | :--- |
| `time` | `string` (ISO 8601) | Дата и час наблюдения | `"2024-09-01T00:00"` |
| `temperature_2m` | `float` | Температура воздуха на высоте 2 м (°C) | `17.4` |
| `relative_humidity_2m` | `int` | Относительная влажность воздуха (%) | `75` |
| `precipitation` | `float` | Количество осадков за час (мм) | `0.0` |
| `wind_speed_10m` | `float` | Скорость ветра на высоте 10 м (км/ч) | `9.2` |
| `surface_pressure` | `float` | Атмосферное давление на уровне поверхности (гПа) | `1007.4` |

## 3. Схема целевой таблицы (`weather.hourly_observations`)

| Колонка | Тип PostgreSQL | Ограничения | Описание |
| :--- | :--- | :--- | :--- |
| `id` | `SERIAL` | `PRIMARY KEY` | Суррогатный первичный ключ |
| `city` | `VARCHAR(64)` | `NOT NULL`, `UNIQUE(city, measured_at)` | Название города |
| `measured_at` | `TIMESTAMP` | `NOT NULL`, `UNIQUE(city, measured_at)` | Временная метка измерения |
| `temperature_c` | `NUMERIC(5, 2)` | `NOT NULL` | Температура (°C) |
| `relative_humidity_pct` | `SMALLINT` | `NOT NULL` | Относительная влажность (%) |
| `precipitation_mm` | `NUMERIC(6, 2)` | `NOT NULL` | Осадки (мм) |
| `wind_speed_kmh` | `NUMERIC(5, 2)` | `NOT NULL` | Скорость ветра (км/ч) |
| `surface_pressure_hpa` | `NUMERIC(6, 2)` | `NOT NULL` | Давление (гПа) |
| `weather_category` | `VARCHAR(32)` | `NOT NULL` | Вычисляемая категория (`warm`, `mild`, `freezing`, `rain`, `rain_or_snow`) |
| `loaded_at` | `TIMESTAMP` | `NOT NULL DEFAULT CURRENT_TIMESTAMP` | Время загрузки записи в БД |

## 4. Архитектура пайплайна

```mermaid
flowchart LR
    A[Open-Meteo REST API<br/>15-дневные окна] -->|HTTP GET / JSON| B[Extract<br/>pandas + requests]
    B -->|Очистка, типы,<br/>категоризация| C[Transform<br/>pandas]
    C -->|Batch Upsert<br/>ON CONFLICT DO UPDATE| D[(PostgreSQL 15<br/>weather.hourly_observations)]
```

## 5. Как запустить с нуля

1. Клонировать репозиторий и перейти в папку проекта:
   ```bash
   git clone <URL_вашего_репозитория>
   cd de-hw-1
   ```
2. Создать файл `.env` на основе шаблона:
   ```bash
   cp .env.example .env
   ```
3. Поднять PostgreSQL в Docker (схема и таблица создадутся автоматически из `init/init.sql`):
   ```bash
   docker compose up -d
   ```
4. Установить зависимости и запустить ноутбук сверху вниз:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   jupyter nbconvert --to notebook --execute --inplace notebooks/etl.ipynb
   ```
5. Проверить количество записей в БД:
   ```bash
   docker exec -it de_hw1_postgres psql -U etl_user -d weather_db -c "SELECT COUNT(*) FROM weather.hourly_observations;"
   ```

## 6. Результат выполнения ноутбука

```text
Всего строк в таблице weather.hourly_observations: 1464
 id |  city  |     measured_at     | temperature_c | relative_humidity_pct | precipitation_mm | wind_speed_kmh | surface_pressure_hpa | weather_category
----+--------+---------------------+---------------+-----------------------+------------------+----------------+----------------------+------------------
  1 | Moscow | 2024-09-01 00:00:00 |         17.40 |                    75 |             0.00 |           9.20 |              1007.40 | mild
  2 | Moscow | 2024-09-01 01:00:00 |         16.90 |                    78 |             0.00 |           8.90 |              1007.50 | mild
  3 | Moscow | 2024-09-01 02:00:00 |         16.50 |                    81 |             0.00 |           8.00 |              1007.30 | mild
  4 | Moscow | 2024-09-01 03:00:00 |         16.20 |                    83 |             0.00 |           8.00 |              1007.00 | mild
  5 | Moscow | 2024-09-01 04:00:00 |         16.30 |                    91 |             0.00 |           9.20 |              1007.10 | mild
```

## 7. Что можно улучшить
- Вынести параметры расписания и города в оркестратор (Apache Airflow или Prefect) для ежедневной инкрементальной дозагрузки за вчерашний день.
- Добавить retry-логику с экспоненциальной задержкой (`urllib3.util.retry.Retry`) при временных сетевых сбоях API.
- Подключить проверку качества данных через Great Expectations или Pandera перед этапом загрузки.

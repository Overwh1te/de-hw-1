CREATE DATABASE weather_dwh;
\c weather_dwh;

CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dds;
CREATE SCHEMA IF NOT EXISTS etl_meta;

-- Таблица хранения прогресса инкрементальной загрузки (watermarks)
CREATE TABLE IF NOT EXISTS etl_meta.watermarks (
    pipeline_name VARCHAR(64) PRIMARY KEY,
    last_loaded_ts TIMESTAMP NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Слой STG: сырые записи батчей из источника
CREATE TABLE IF NOT EXISTS stg.weather_raw (
    batch_id VARCHAR(64) NOT NULL,
    source_mode VARCHAR(16) NOT NULL,
    city VARCHAR(64) NOT NULL,
    measured_at VARCHAR(32) NOT NULL,
    temperature_2m DOUBLE PRECISION,
    relative_humidity_2m INTEGER,
    precipitation DOUBLE PRECISION,
    wind_speed_10m DOUBLE PRECISION,
    surface_pressure DOUBLE PRECISION,
    ingested_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_stg_batch_city_ts UNIQUE (batch_id, city, measured_at)
);

CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dds;
CREATE SCHEMA IF NOT EXISTS dm;
CREATE SCHEMA IF NOT EXISTS etl_meta;

-- Входной слой ODS (структура 1-в-1 из ДЗ-2)
CREATE TABLE IF NOT EXISTS ods.ods_weather_hourly (
    city VARCHAR(64) NOT NULL,
    measured_at TIMESTAMP NOT NULL,
    temperature_c NUMERIC(5, 2) NOT NULL,
    relative_humidity_pct SMALLINT NOT NULL,
    precipitation_mm NUMERIC(6, 2) NOT NULL,
    wind_speed_kmh NUMERIC(5, 2) NOT NULL,
    surface_pressure_hpa NUMERIC(6, 2) NOT NULL,
    weather_category VARCHAR(32) NOT NULL,
    batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (city, measured_at)
);

-- Входное измерение SCD Type 2 из ДЗ-2
CREATE TABLE IF NOT EXISTS dds.dim_city_weather_regime (
    city VARCHAR(64) NOT NULL,
    dominant_regime VARCHAR(32) NOT NULL,
    avg_pressure_hpa NUMERIC(6, 1) NOT NULL,
    last_observation_ts TIMESTAMP NOT NULL,
    dbt_valid_from TIMESTAMP NOT NULL,
    dbt_valid_to TIMESTAMP,
    PRIMARY KEY (city, dbt_valid_from)
);

-- Вотермарка инкрементального обновления витрины
CREATE TABLE IF NOT EXISTS etl_meta.mart_watermarks (
    mart_name VARCHAR(64) PRIMARY KEY,
    last_source_updated_at TIMESTAMP NOT NULL,
    refreshed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Целевая аналитическая витрина (физическая таблица)
CREATE TABLE IF NOT EXISTS dm.daily_weather_summary (
    city VARCHAR(64) NOT NULL,
    obs_date DATE NOT NULL,
    hours_count SMALLINT NOT NULL CHECK (hours_count BETWEEN 1 AND 24),
    avg_temp_c NUMERIC(5, 2) NOT NULL,
    min_temp_c NUMERIC(5, 2) NOT NULL,
    max_temp_c NUMERIC(5, 2) NOT NULL,
    temp_range_c NUMERIC(5, 2) NOT NULL,
    avg_humidity_pct NUMERIC(5, 2) NOT NULL,
    total_precipitation_mm NUMERIC(7, 2) NOT NULL,
    rainy_hours SMALLINT NOT NULL,
    rainy_share_pct NUMERIC(5, 2) NOT NULL,
    max_wind_kmh NUMERIC(5, 2) NOT NULL,
    avg_pressure_hpa NUMERIC(6, 2) NOT NULL,
    dominant_category VARCHAR(32) NOT NULL,
    scd2_regime VARCHAR(32) NOT NULL,
    scd2_ref_pressure_hpa NUMERIC(6, 1) NOT NULL,
    mart_updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (city, obs_date)
);

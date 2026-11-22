CREATE SCHEMA IF NOT EXISTS weather;

CREATE TABLE IF NOT EXISTS weather.hourly_observations (
    id SERIAL PRIMARY KEY,
    city VARCHAR(64) NOT NULL,
    measured_at TIMESTAMP NOT NULL,
    temperature_c NUMERIC(5, 2) NOT NULL,
    relative_humidity_pct SMALLINT NOT NULL,
    precipitation_mm NUMERIC(6, 2) NOT NULL,
    wind_speed_kmh NUMERIC(5, 2) NOT NULL,
    surface_pressure_hpa NUMERIC(6, 2) NOT NULL,
    weather_category VARCHAR(32) NOT NULL,
    loaded_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_city_measured_at UNIQUE (city, measured_at)
);

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg2
import requests
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context
from psycopg2.extras import execute_values

logger = logging.getLogger("airflow.task")

DWH_CONFIG = {
    "host": os.getenv("DWH_HOST", "postgres"),
    "port": int(os.getenv("DWH_PORT", "5432")),
    "dbname": os.getenv("DWH_DB", "weather_dwh"),
    "user": os.getenv("DWH_USER", "airflow"),
    "password": os.getenv("DWH_PASSWORD", "airflow"),
}
API_BASE_URL = os.getenv("API_BASE_URL", "https://archive-api.open-meteo.com/v1/archive")


def _get_watermark(pipeline_name: str) -> datetime | None:
    with psycopg2.connect(**DWH_CONFIG) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT last_loaded_ts FROM etl_meta.watermarks WHERE pipeline_name = %s;",
                (pipeline_name,),
            )
            row = cur.fetchone()
            return row[0] if row else None


@dag(
    dag_id="weather_incremental_etl",
    description="Инкрементальный ETL-пайплайн погоды: Open-Meteo API/File -> STG -> ODS -> DQ -> SCD2 (dbt)",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        "owner": "vadim_kozlov",
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
    },
    params={
        "mode": "api",
        "city": "Moscow",
        "latitude": 55.7558,
        "longitude": 37.6173,
        "start_date": "2024-10-01",
        "end_date": "2024-10-03",
        "file_path": "/opt/airflow/sample_data/batch_valid.json",
        "batch_id": "batch_2024_10_01_03",
        "ignore_watermark": False,
    },
    tags=["de-hw2", "incremental", "dbt", "scd2"],
)
def weather_incremental_etl():
    @task(task_id="extract_to_stg")
    def extract_to_stg() -> dict[str, Any]:
        ctx = get_current_context()
        params = ctx["params"]
        mode = params.get("mode", "api")
        batch_id = params.get("batch_id", f"batch_{datetime.utcnow().strftime('%Y%m%d%H%M%S')}")
        ignore_wm = bool(params.get("ignore_watermark", False))

        watermark = None if ignore_wm else _get_watermark("weather_hourly")
        logger.info("Старт Extract | mode=%s | batch_id=%s | watermark=%s", mode, batch_id, watermark)

        if mode == "file":
            file_path = Path(params["file_path"])
            if not file_path.exists():
                raise FileNotFoundError(f"Файл не найден: {file_path}")
            payload = json.loads(file_path.read_text(encoding="utf-8"))
            city = payload.get("city", params.get("city", "Moscow"))
            hourly = payload["hourly"]
        else:
            city = params.get("city", "Moscow")
            query = {
                "latitude": params.get("latitude", 55.7558),
                "longitude": params.get("longitude", 37.6173),
                "start_date": params["start_date"],
                "end_date": params["end_date"],
                "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,surface_pressure",
                "timezone": "Europe/Moscow",
            }
            resp = requests.get(API_BASE_URL, params=query, timeout=20)
            resp.raise_for_status()
            payload = resp.json()
            hourly = payload["hourly"]

        times = hourly["time"]
        rows = []
        max_ts_str = None

        for i, ts_str in enumerate(times):
            ts_dt = datetime.fromisoformat(ts_str)
            if watermark is not None and ts_dt <= watermark:
                continue

            rows.append((
                batch_id,
                mode,
                city,
                ts_str,
                hourly["temperature_2m"][i],
                hourly["relative_humidity_2m"][i],
                hourly["precipitation"][i],
                hourly["wind_speed_10m"][i],
                hourly["surface_pressure"][i],
            ))
            if max_ts_str is None or ts_str > max_ts_str:
                max_ts_str = ts_str

        if not rows:
            logger.info("Новых записей после watermark=%s не обнаружено.", watermark)
            return {"inserted": 0, "max_ts": watermark.isoformat() if watermark else None, "batch_id": batch_id}

        insert_sql = """
            INSERT INTO stg.weather_raw (
                batch_id, source_mode, city, measured_at,
                temperature_2m, relative_humidity_2m, precipitation,
                wind_speed_10m, surface_pressure
            )
            VALUES %s
            ON CONFLICT (batch_id, city, measured_at) DO UPDATE SET
                temperature_2m = EXCLUDED.temperature_2m,
                relative_humidity_2m = EXCLUDED.relative_humidity_2m,
                precipitation = EXCLUDED.precipitation,
                wind_speed_10m = EXCLUDED.wind_speed_10m,
                surface_pressure = EXCLUDED.surface_pressure,
                ingested_at = CURRENT_TIMESTAMP;
        """
        with psycopg2.connect(**DWH_CONFIG) as conn:
            with conn.cursor() as cur:
                execute_values(cur, insert_sql, rows)
            conn.commit()

        logger.info("STG загружен: %d строк | max_ts=%s", len(rows), max_ts_str)
        return {"inserted": len(rows), "max_ts": max_ts_str, "batch_id": batch_id}

    dbt_run_layers = BashOperator(
        task_id="dbt_run_layers",
        bash_command="cd /opt/airflow/dbt && DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true dbt run --profiles-dir /opt/airflow/dbt",
    )

    dbt_test_dq = BashOperator(
        task_id="dbt_test_dq",
        bash_command="cd /opt/airflow/dbt && DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true dbt test --profiles-dir /opt/airflow/dbt",
        retries=0,  # DQ-ошибка должна сразу переводить задачу в FAILED без повторных попыток
    )

    dbt_snapshot_scd2 = BashOperator(
        task_id="dbt_snapshot_scd2",
        bash_command="cd /opt/airflow/dbt && DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true dbt snapshot --profiles-dir /opt/airflow/dbt",
    )

    @task(task_id="update_watermark")
    def update_watermark(extract_meta: dict[str, Any]) -> None:
        max_ts = extract_meta.get("max_ts")
        batch_id = extract_meta.get("batch_id", "unknown")
        if not max_ts:
            logger.info("Watermark не обновлён (нет новых записей).")
            return

        sql = """
            INSERT INTO etl_meta.watermarks (pipeline_name, last_loaded_ts, last_batch_id, updated_at)
            VALUES ('weather_hourly', %s, %s, CURRENT_TIMESTAMP)
            ON CONFLICT (pipeline_name) DO UPDATE SET
                last_loaded_ts = GREATEST(etl_meta.watermarks.last_loaded_ts, EXCLUDED.last_loaded_ts),
                last_batch_id = EXCLUDED.last_batch_id,
                updated_at = CURRENT_TIMESTAMP;
        """
        with psycopg2.connect(**DWH_CONFIG) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (datetime.fromisoformat(max_ts), batch_id))
            conn.commit()

        logger.info("Watermark обновлён: last_loaded_ts=%s | batch_id=%s", max_ts, batch_id)

    meta = extract_to_stg()
    meta >> dbt_run_layers >> dbt_test_dq >> dbt_snapshot_scd2 >> update_watermark(meta)


weather_incremental_etl()

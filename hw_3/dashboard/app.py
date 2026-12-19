import os
import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

st.set_page_config(page_title="NimbusWeather BI — Витрина ДЗ-3", layout="wide")

PG_CFG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "weather_dwh"),
    "user": os.getenv("POSTGRES_USER", "dwh_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "dwh_secret_2026"),
}

@st.cache_data(ttl=10)
def load_mart() -> pd.DataFrame:
    with psycopg2.connect(**PG_CFG) as conn:
        return pd.read_sql(
            """
            SELECT
                city,
                obs_date,
                hours_count,
                avg_temp_c,
                min_temp_c,
                max_temp_c,
                temp_range_c,
                avg_humidity_pct,
                total_precipitation_mm,
                rainy_hours,
                rainy_share_pct,
                max_wind_kmh,
                avg_pressure_hpa,
                dominant_category,
                scd2_regime,
                scd2_ref_pressure_hpa
            FROM dm.daily_weather_summary
            ORDER BY obs_date ASC;
            """,
            conn,
        )

st.title("Аналитическая витрина погоды (dm.daily_weather_summary)")
st.caption("Источник: PostgreSQL (ODS + DDS SCD2 из ДЗ-2) · Гранулярность: 1 город × 1 календарный день")

df = load_mart()

st.sidebar.header("Фильтры")
all_regimes = sorted(df["dominant_category"].unique().tolist())
selected_regimes = st.sidebar.multiselect(
    "Доминирующий тип погоды за день",
    options=all_regimes,
    default=all_regimes,
)
min_d, max_d = df["obs_date"].min(), df["obs_date"].max()
date_range = st.sidebar.date_input("Период наблюдений", value=(min_d, max_d), min_value=min_d, max_value=max_d)

if isinstance(date_range, tuple) and len(date_range) == 2:
    d_from, d_to = date_range
else:
    d_from, d_to = min_d, max_d

filtered = df[
    (df["dominant_category"].isin(selected_regimes))
    & (df["obs_date"] >= d_from)
    & (df["obs_date"] <= d_to)
].copy()

total_hours = int(filtered["hours_count"].sum()) if not filtered.empty else 0
weighted_temp = (
    float((filtered["avg_temp_c"] * filtered["hours_count"]).sum() / total_hours)
    if total_hours > 0
    else 0.0
)
total_precip = float(filtered["total_precipitation_mm"].sum()) if not filtered.empty else 0.0
rainy_share = (
    float(100.0 * filtered["rainy_hours"].sum() / total_hours)
    if total_hours > 0
    else 0.0
)

c1, c2, c3, c4 = st.columns(4)
c1.metric("Дней в выборке", f"{filtered['obs_date'].nunique()} дн.")
c2.metric("Средняя температура (взвеш. по часам)", f"{weighted_temp:.2f} °C")
c3.metric("Сумма осадков", f"{total_precip:.2f} мм")
c4.metric("Доля дождливых часов (> 0.2 мм/ч)", f"{rainy_share:.2f} %")

left, right = st.columns(2)
with left:
    fig_temp = px.line(
        filtered,
        x="obs_date",
        y=["min_temp_c", "avg_temp_c", "max_temp_c"],
        markers=True,
        title="Динамика дневных температур (°C)",
        labels={"obs_date": "Дата", "value": "Температура (°C)", "variable": "Показатель"},
    )
    st.plotly_chart(fig_temp, use_container_width=True)

with right:
    fig_precip = px.bar(
        filtered,
        x="obs_date",
        y="total_precipitation_mm",
        color="dominant_category",
        title="Суточные осадки (мм) по доминирующему режиму",
        labels={
            "obs_date": "Дата",
            "total_precipitation_mm": "Осадки (мм)",
            "dominant_category": "Режим дня",
        },
    )
    st.plotly_chart(fig_precip, use_container_width=True)

st.subheader("Детальная таблица витрины dm.daily_weather_summary")
st.dataframe(filtered, use_container_width=True, hide_index=True)

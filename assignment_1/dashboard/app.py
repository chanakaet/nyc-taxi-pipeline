"""Assignment 1, Task 5 — single-page Streamlit dashboard.

Answers the three questions the brief asks for straight off the star schema
built in Task 2 and populated in Task 3:
  1. Average fare amount per mile
  2. Peak hours for taxi rides
  3. Total revenue by payment type

Every query below is the same SQL as sql/metrics_queries.sql (kept in sync
deliberately — this file adds only a `source_month` filter parameter on top,
so what you see here is provably the same metric the SQL file documents
standalone, not a reimplementation that could drift from it).

Run with: streamlit run dashboard/app.py  (see README / `make dashboard`)
"""
import sys
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import text

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from etl.config import DATABASE_URL  # noqa: E402
from etl.db import get_engine  # noqa: E402

# --- Palette (validated categorical + status colors) ---------------------
CAT = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#4a3aa7", "#e34948"]
INK_PRIMARY = "#0b0b0b"
INK_SECONDARY = "#52514e"
INK_MUTED = "#898781"
GRIDLINE = "#e1e0d9"
SURFACE = "#fcfcfb"

st.set_page_config(page_title="NYC Taxi — Analytics", layout="wide")


@st.cache_resource
def _engine():
    return get_engine()


@st.cache_data(ttl=300)
def get_months() -> list[str]:
    with _engine().connect() as conn:
        rows = conn.execute(text("SELECT DISTINCT source_month FROM fact_taxi_trips ORDER BY 1"))
        return [r[0] for r in rows]


@st.cache_data(ttl=300)
def get_headline_metrics(months: tuple[str, ...]) -> dict:
    with _engine().connect() as conn:
        row = conn.execute(
            text("""
                SELECT
                    COUNT(*)                                                     AS trip_count,
                    ROUND(SUM(total_amount)::numeric, 2)                          AS total_revenue,
                    ROUND(AVG(fare_amount / NULLIF(trip_distance, 0))::numeric, 2) AS avg_fare_per_mile
                FROM fact_taxi_trips
                WHERE source_month = ANY(:months)
                  AND trip_distance > 0 AND fare_amount > 0
            """),
            {"months": list(months)},
        ).mappings().one()
        return dict(row)


@st.cache_data(ttl=300)
def get_avg_fare_per_mile_by_month(months: tuple[str, ...]) -> pd.DataFrame:
    query = text("""
        SELECT source_month,
               ROUND(AVG(fare_amount / trip_distance)::numeric, 2) AS avg_fare_per_mile,
               COUNT(*) AS trips_considered
        FROM fact_taxi_trips
        WHERE trip_distance > 0 AND fare_amount > 0
          AND source_month = ANY(:months)
        GROUP BY source_month
        ORDER BY source_month
    """)
    with _engine().connect() as conn:
        return pd.read_sql(query, conn, params={"months": list(months)})


@st.cache_data(ttl=300)
def get_peak_hours(months: tuple[str, ...]) -> pd.DataFrame:
    query = text("""
        SELECT dd.hour,
               CASE WHEN dd.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
               COUNT(*) AS trip_count
        FROM fact_taxi_trips ft
        JOIN dim_datetime dd ON dd.datetime_id = ft.pickup_datetime_id
        WHERE ft.source_month = ANY(:months)
        GROUP BY dd.hour, day_type
        ORDER BY dd.hour
    """)
    with _engine().connect() as conn:
        return pd.read_sql(query, conn, params={"months": list(months)})


@st.cache_data(ttl=300)
def get_revenue_by_payment_type(months: tuple[str, ...]) -> pd.DataFrame:
    query = text("""
        SELECT dpt.description AS payment_type,
               COUNT(*) AS trip_count,
               ROUND(SUM(ft.total_amount)::numeric, 2) AS total_revenue
        FROM fact_taxi_trips ft
        JOIN dim_payment_type dpt ON dpt.payment_type_id = ft.payment_type_id
        WHERE ft.source_month = ANY(:months)
        GROUP BY dpt.description
        ORDER BY total_revenue DESC
    """)
    with _engine().connect() as conn:
        return pd.read_sql(query, conn, params={"months": list(months)})


def _style(fig: go.Figure, title: str) -> go.Figure:
    fig.update_layout(
        title=dict(text=title, font=dict(color=INK_PRIMARY, size=16)),
        plot_bgcolor=SURFACE,
        paper_bgcolor=SURFACE,
        font=dict(color=INK_SECONDARY),
        margin=dict(l=40, r=20, t=50, b=40),
        legend=dict(bgcolor="rgba(0,0,0,0)"),
    )
    fig.update_xaxes(gridcolor=GRIDLINE, zeroline=False)
    fig.update_yaxes(gridcolor=GRIDLINE, zeroline=False)
    return fig


# --- Page ------------------------------------------------------------------
st.title("NYC Yellow Taxi — Trip Analytics")
st.caption("Assignment 1 · Task 5 — built on the star schema from Task 2, populated by the Task 3 ETL")

all_months = get_months()
if not all_months:
    st.warning("fact_taxi_trips is empty — run `make etl` first to load data.")
    st.stop()

selected = st.multiselect("Month(s)", options=all_months, default=all_months)
if not selected:
    st.info("Select at least one month.")
    st.stop()
months = tuple(selected)

metrics = get_headline_metrics(months)
c1, c2, c3 = st.columns(3)
c1.metric("Total trips", f"{metrics['trip_count']:,}")
c2.metric("Total revenue", f"${metrics['total_revenue']:,.0f}")
c3.metric("Avg fare / mile", f"${metrics['avg_fare_per_mile']:.2f}")

st.divider()

left, right = st.columns(2)

with left:
    st.subheader("Peak hours for taxi rides")
    peak = get_peak_hours(months)
    fig = go.Figure()
    for i, day_type in enumerate(["Weekday", "Weekend"]):
        d = peak[peak["day_type"] == day_type]
        fig.add_bar(x=d["hour"], y=d["trip_count"], name=day_type, marker_color=CAT[i])
    fig.update_layout(barmode="group", xaxis_title="Hour of day (pickup)", yaxis_title="Trips")
    st.plotly_chart(_style(fig, "Trips by pickup hour"), use_container_width=True)

    top_hour = peak.groupby("hour")["trip_count"].sum().idxmax()
    st.caption(f"Busiest pickup hour overall: **{top_hour}:00–{top_hour + 1}:00**")

with right:
    st.subheader("Total revenue by payment type")
    rev = get_revenue_by_payment_type(months)
    fig = go.Figure(go.Bar(
        x=rev["total_revenue"], y=rev["payment_type"], orientation="h",
        marker_color=CAT[0],
    ))
    fig.update_layout(xaxis_title="Total revenue ($)", yaxis_title="")
    st.plotly_chart(_style(fig, "Revenue by payment type"), use_container_width=True)
    st.dataframe(rev, hide_index=True, use_container_width=True)

st.divider()
st.subheader("Average fare per mile, by month")
fare = get_avg_fare_per_mile_by_month(months)
fig = go.Figure(go.Scatter(
    x=fare["source_month"], y=fare["avg_fare_per_mile"],
    mode="lines+markers", line=dict(color=CAT[0], width=2), marker=dict(size=8),
))
fig.update_layout(xaxis_title="Month", yaxis_title="Avg fare per mile ($)")
st.plotly_chart(_style(fig, "Avg fare / mile trend"), use_container_width=True)

st.caption(f"Connected to `{DATABASE_URL.split('@')[-1]}` · queries mirror sql/metrics_queries.sql")

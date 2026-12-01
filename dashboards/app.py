"""Minimal Streamlit dashboard over the ADS layer."""
from __future__ import annotations

import os

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine

st.set_page_config(page_title="Clickstream Metrics", page_icon="chart", layout="wide")


@st.cache_resource
def get_engine():
    dsn = "postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}".format(
        user=os.getenv("POSTGRES_USER", "de"),
        pwd=os.getenv("POSTGRES_PASSWORD", "de_pipeline"),
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        db=os.getenv("POSTGRES_DB", "warehouse"),
    )
    return create_engine(dsn)


@st.cache_data(ttl=300)
def load_daily() -> pd.DataFrame:
    query = "select * from analytics.dws_daily_metrics order by dt"
    return pd.read_sql(query, get_engine())


st.title("Clickstream Metrics")
st.caption("Source: analytics.dws_daily_metrics")

try:
    df = load_daily()
except Exception as exc:  # noqa: BLE001
    st.error(f"Cannot query the warehouse: {exc}")
    st.stop()

if df.empty:
    st.info("No rows yet. Run the pipeline first.")
    st.stop()

latest = df.iloc[-1]
c1, c2, c3, c4 = st.columns(4)
c1.metric("DAU", f"{int(latest['dau']):,}")
c2.metric("Events", f"{int(latest['total_events']):,}")
c3.metric("Purchases", f"{int(latest['purchases']):,}")
c4.metric("Purchase rate", f"{latest['purchase_rate_pct']}%")

st.subheader("Daily active users")
st.line_chart(df.set_index("dt")["dau"])

st.subheader("Events per day")
st.bar_chart(df.set_index("dt")[["total_events", "purchases"]])

st.subheader("Raw table")
st.dataframe(df, use_container_width=True)

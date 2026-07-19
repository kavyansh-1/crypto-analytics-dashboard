import os
from datetime import datetime, timedelta

import streamlit as st
import pandas as pd
import plotly.express as px
import psycopg2
from dotenv import load_dotenv

load_dotenv()

st.set_page_config(
    page_title="Crypto Analytics DashBoard",
    page_icon="📊",
    layout="wide",
)

DATABASE_URL = os.getenv("DATABASE_URL")


@st.cache_resource
def get_connection():
    conn = psycopg2.connect(DATABASE_URL)
    conn.autocommit = True  # avoids "transaction aborted" cascades on read-only queries
    return conn


@st.cache_data(ttl=60)
def run_query(query, params=None):
    conn = get_connection()
    return pd.read_sql(query, conn, params=params)


def safe_query(query, params=None, empty_cols=None):
    """Run a query; return an empty DataFrame with the right columns if the table doesn't exist yet."""
    try:
        return run_query(query, params)
    except Exception as e:
        # Reset the cached connection's transaction state so later queries aren't blocked
        try:
            get_connection().rollback()
        except Exception:
            pass
        st.warning(f"Could not load data: {e}")
        return pd.DataFrame(columns=empty_cols or [])


st.title("📊 Crypto Analytics Dashboard")
st.caption(
    "Live pipeline health + batch analytics, pulled from a dbt medallion warehouse "
    "and a real-time Kafka streaming feed — both backed by the same Supabase Postgres instance."
)

# ---------------------------------------------------------------------------
# SECTION 1 — Live streaming feed (proves the Kafka pipeline is alive)
# ---------------------------------------------------------------------------
st.header("🔴 Live Price Feed")
st.caption("Sourced from `streaming_crypto_prices`, populated in real time by the Kafka consumer.")

live_df = safe_query(
    """
    SELECT DISTINCT ON (coin_id)
        coin_id, price_usd, change_24h_pct, fetched_at, consumed_at
    FROM streaming_crypto_prices
    ORDER BY coin_id, consumed_at DESC
    """,
    empty_cols=["coin_id", "price_usd", "change_24h_pct", "fetched_at", "consumed_at"],
)

if live_df.empty:
    st.info("No streaming data yet — make sure producer.py and consumer.py are running.")
else:
    cols = st.columns(len(live_df))
    for col, (_, row) in zip(cols, live_df.iterrows()):
        delta = f"{row['change_24h_pct']:.2f}%" if pd.notnull(row["change_24h_pct"]) else "N/A"
        col.metric(
            label=row["coin_id"].capitalize(),
            value=f"${row['price_usd']:,.4f}" if row["price_usd"] < 1 else f"${row['price_usd']:,.2f}",
            delta=delta,
        )

    latest_ingest = live_df["consumed_at"].max()
    st.caption(f"Last event ingested: {latest_ingest}")

    recent_df = safe_query(
        """
        SELECT coin_id, price_usd, consumed_at
        FROM streaming_crypto_prices
        WHERE consumed_at > %s
        ORDER BY consumed_at ASC
        """,
        params=(datetime.utcnow() - timedelta(hours=1),),
        empty_cols=["coin_id", "price_usd", "consumed_at"],
    )
    if not recent_df.empty:
        fig = px.line(
            recent_df, x="consumed_at", y="price_usd", color="coin_id",
            title="Live price trend (last hour of ingested events)",
        )
        st.plotly_chart(fig, use_container_width=True)

st.divider()

# ---------------------------------------------------------------------------
# SECTION 2 — dbt gold layer (batch / medallion architecture)
# ---------------------------------------------------------------------------
st.header("🏆 Top Gainers")
st.caption("From the dbt gold-layer model `top_gainers`.")

gainers_df = safe_query(
    """
    SELECT coin_id, symbol, name,
           CAST(current_price AS numeric) AS current_price,
           price_change_percentage_24h,
           market_cap_rank
    FROM top_gainers
    ORDER BY price_change_percentage_24h DESC
    LIMIT 10
    """,
    empty_cols=["coin_id", "symbol", "name", "current_price", "price_change_percentage_24h", "market_cap_rank"],
)

if gainers_df.empty:
    st.info("No data in `top_gainers` yet — run your dbt models first (`dbt run`).")
else:
    fig = px.bar(
        gainers_df, x="coin_id", y="price_change_percentage_24h",
        title="Top 10 gainers (24h % change)", text="price_change_percentage_24h",
    )
    st.plotly_chart(fig, use_container_width=True)
    st.dataframe(gainers_df, use_container_width=True)

col1, col2 = st.columns(2)

with col1:
    st.subheader("💰 Market Cap Tiers")
    tiers_df = safe_query(
        """
        SELECT market_cap_tier, COUNT(*) AS coin_count
        FROM market_cap_tiersn 
        GROUP BY market_cap_tier
        ORDER BY coin_count DESC
        """,
        empty_cols=["market_cap_tier", "coin_count"],
    )
    if tiers_df.empty:
        st.info("No data in `market_cap_tiers` yet.")
    else:
        fig = px.pie(
            tiers_df, names="market_cap_tier", values="coin_count",
            title="Distribution by market cap tier",
        )
        st.plotly_chart(fig, use_container_width=True)
 
with col2:
    st.subheader("📈 Volume Leaders")
    volume_df = safe_query(
        """
        SELECT coin_id, symbol, name, current_price, total_volume, price_change_percentage_24h
        FROM volume_leaders
        ORDER BY total_volume DESC
        LIMIT 10
        """,
        empty_cols=["coin_id", "symbol", "name", "current_price", "total_volume", "price_change_percentage_24h"],
    )
    if volume_df.empty:
        st.info("No data in `volume_leaders` yet.")
    else:
        fig = px.bar(volume_df, x="coin_id", y="total_volume", title="Top 10 by 24h volume")
        st.plotly_chart(fig, use_container_width=True)
 
st.divider()
st.caption(
    "Built on a 5-stage data engineering pipeline: incremental API ingestion → "
    "Airflow orchestration → dbt medallion transformation → Kafka real-time streaming → "
    "this Streamlit analytics layer."
)
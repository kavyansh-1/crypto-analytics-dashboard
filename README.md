# Crypto Analytics Dashboard

An interactive Streamlit dashboard that unifies real-time and batch crypto data - the presentation layer sitting on top of a 5-stage data engineering pipeline (incremental ingestion, Airflow orchestration, dbt medallion architecture, and Kafka event streaming).

## What This Is

This app does **no data transformation of its own**. It's a thin, read-only visualization layer that queries tables already produced by the rest of the pipeline:

- The **dbt gold layer** (`top_gainers`, `market_cap_tiers`, `volume_leaders`) - batch-transformed, tested, and materialized by dbt from a medallion (Bronze → Silver → Gold) architecture
- The **live streaming table** (`streaming_crypto_prices`) - populated in real time by a Kafka consumer

Keeping transformation logic entirely inside dbt, and using this app only to `SELECT` and chart the results, mirrors how a real BI layer (Looker, Metabase, Tableau) sits on top of a warehouse - it's a presentation layer, not a second copy of the transformation logic.

## Architecture

```
                    ┌─────────────────────────────┐
CoinGecko API ──▶   │  dbt medallion warehouse     │ ──▶  top_gainers
                    │  Bronze → Silver → Gold      │      market_cap_tiers
                    └─────────────────────────────┘      volume_leaders
                                                                │
CoinGecko API ──▶  Kafka producer ──▶ Kafka ──▶ consumer ──▶  streaming_crypto_prices
                                                                │
                                                                ▼
                                                     ┌───────────────────┐
                                                     │  app.py (Streamlit)│
                                                     │  reads both, charts│
                                                     └───────────────────┘
```

Both data sources live in the same Supabase Postgres instance; the dashboard queries them independently and renders each in its own section.

## Tech Stack

- **Python 3.14**, `uv` for dependency management
- **Streamlit** for the UI
- **Plotly Express** for charts
- **psycopg2** + **pandas** for querying Postgres
- **PostgreSQL** on Supabase (session pooler, port 6543)

## Project Structure

```
crypto-analytics-dashboard/
├── README.md
├── app.py               # Single-file Streamlit app
├── pyproject.toml
├── uv.lock
├── .env.example          # Template for required environment variables
├── .env                   # DB credentials (not committed)
└── .gitignore
```

## Dashboard Sections

**🔴 Live Price Feed** - latest price per coin from `streaming_crypto_prices`, refreshed via a 60-second query cache, plus a line chart of the last hour of ingested events. This section is the proof that the upstream Kafka pipeline is actually running, not just a static snapshot.

**🏆 Top Gainers** - top 10 coins by 24h % price change, from the dbt `top_gainers` gold model.

**💰 Market Cap Tiers** - pie chart showing the distribution of coins across market cap tiers (Large / Mid / Small Cap), aggregated from the dbt `market_cap_tiers` gold model.

**📈 Volume Leaders** - top 10 coins by 24h trading volume, from the dbt `volume_leaders` gold model.

## Setup & Running Locally

**1. Install dependencies:**
```bash
uv sync
```

**2. Configure environment variables** — create `.env`:
```bash
DATABASE_URL=postgresql://<user>:<password>@<pooler-host>:6543/postgres
```
Use Supabase's **connection pooler** URI (port 6543), not the direct connection (port 5432) - the direct-connection hostname resolves to IPv6 only, which is frequently unreachable from WSL2's default network configuration.

**3. Make sure upstream data exists:**
- Run `dbt run` in the [crypto-dbt-warehouse](https://github.com/kavyansh-1/crypto-dbt-warehouse) project to populate the gold-layer tables
- Run the producer and consumer in [kafka-crypto-streaming](https://github.com/kavyansh-1/kafka-crypto-streaming) to populate `streaming_crypto_prices` (optional - the Live Price Feed section degrades gracefully with an info message if this table is empty)

**4. Run the app:**
```bash
uv run streamlit run app.py
```

Open `http://localhost:8501` in your browser.

## Design Notes

- **Connection caching with `@st.cache_resource`** avoids opening a new Postgres connection on every Streamlit rerun; the connection is set to `autocommit = True` specifically so that a single failed query doesn't poison the transaction state for every other query sharing that cached connection.
- **Query result caching with `@st.cache_data(ttl=60)`** keeps the dashboard responsive without hammering the database on every widget interaction, while still refreshing often enough to reflect the live streaming feed.
- **`safe_query()` wrapper** — every query is wrapped so that a missing or empty upstream table renders a clear "no data yet" message with instructions, instead of crashing the whole app. This matters because this dashboard depends on two independently-run pipelines (dbt and Kafka) that may not always be populated when the app starts.


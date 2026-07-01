"""
Stock analytics pipeline — fetch Yahoo Finance data and load it into BigQuery.

What it does, end to end:
  1. Downloads 5 years of daily prices for 8 tickers from Yahoo Finance
  2. Loads them into BigQuery table  stock_analytics.raw_prices  (full refresh)
  3. Rebuilds the clean fact table  stock_analytics.fct_daily_prices
  (The view vw_price_metrics reads from the fact table, so it updates automatically.)

How to run locally:
  1. pip install yfinance pandas google-cloud-bigquery pandas-gbq
  2. python fetch_stock_data.py

Authentication:
  Uses the service account key file 'service-account-key.json' in this folder
  when running locally. In GitHub Actions, the key is provided via an env var
  (GOOGLE_APPLICATION_CREDENTIALS) instead.
"""

import os
import yfinance as yf
import pandas as pd
from google.cloud import bigquery

# ---- Config -----------------------------------------------------------------
PROJECT = "stock-analysis-501119"
DATASET = "stock_analytics"
RAW_TABLE = f"{PROJECT}.{DATASET}.raw_prices"
TICKERS = ["AAPL", "MSFT", "GOOGL", "AMZN", "NVDA", "META", "TSLA", "SPY"]

HERE = os.path.dirname(os.path.abspath(__file__))
KEY_PATH = os.path.join(HERE, "service-account-key.json")

# If the key file exists locally, use it. (In GitHub Actions the credentials
# env var is already set, so we skip this.)
if os.path.exists(KEY_PATH) and "GOOGLE_APPLICATION_CREDENTIALS" not in os.environ:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = KEY_PATH


# ---- 1. Download prices -----------------------------------------------------
def fetch_prices():
    frames = []
    for ticker in TICKERS:
        print(f"Downloading {ticker} ...")
        df = yf.download(
            ticker, period="5y", interval="1d",
            auto_adjust=False, progress=False,
        )
        if df.empty:
            print(f"  WARNING: no data for {ticker}, skipping")
            continue
        df = df.reset_index()
        df.columns = [c[0] if isinstance(c, tuple) else c for c in df.columns]
        df["ticker"] = ticker
        frames.append(df)

    prices = pd.concat(frames, ignore_index=True)
    prices.columns = [str(c).lower().replace(" ", "_") for c in prices.columns]
    prices = prices[["date", "ticker", "open", "high", "low",
                     "close", "adj_close", "volume"]]
    prices["date"] = pd.to_datetime(prices["date"]).dt.date
    return prices


# ---- 2. Load into BigQuery --------------------------------------------------
def load_to_bigquery(prices, client):
    schema = [
        bigquery.SchemaField("date", "DATE"),
        bigquery.SchemaField("ticker", "STRING"),
        bigquery.SchemaField("open", "FLOAT"),
        bigquery.SchemaField("high", "FLOAT"),
        bigquery.SchemaField("low", "FLOAT"),
        bigquery.SchemaField("close", "FLOAT"),
        bigquery.SchemaField("adj_close", "FLOAT"),
        bigquery.SchemaField("volume", "INTEGER"),
    ]
    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition="WRITE_TRUNCATE",  # replace the table each run
    )
    job = client.load_table_from_dataframe(prices, RAW_TABLE, job_config=job_config)
    job.result()  # wait for it to finish
    print(f"Loaded {len(prices)} rows into {RAW_TABLE}")


# ---- 3. Rebuild the clean fact table ---------------------------------------
def rebuild_fact_table(client):
    sql = f"""
    CREATE OR REPLACE TABLE `{PROJECT}.{DATASET}.fct_daily_prices` AS
    SELECT
      ticker,
      CAST(date AS DATE)    AS trade_date,
      open, high, low, close, adj_close,
      CAST(volume AS INT64) AS volume
    FROM `{RAW_TABLE}`
    WHERE close IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY ticker, CAST(date AS DATE) ORDER BY date
    ) = 1;
    """
    client.query(sql).result()
    print("Rebuilt fct_daily_prices (vw_price_metrics updates automatically)")


def main():
    client = bigquery.Client(project=PROJECT)
    prices = fetch_prices()
    load_to_bigquery(prices, client)
    rebuild_fact_table(client)
    print("\nPipeline complete.")


if __name__ == "__main__":
    main()

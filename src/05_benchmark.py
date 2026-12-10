"""Benchmark: same volatility computation with pandas (wide CSV), DuckDB on long CSV
and DuckDB on the silver Parquet. Run with: uv run python src/05_benchmark.py

Needs data/eurofxref-hist.csv and the silver Parquet synced locally:
aws s3 sync s3://$KUBERNETES_NAMESPACE/silver/eurofxref/ data/silver_local/ --exclude "_SUCCESS"
"""
import time

import duckdb
import numpy as np
import pandas as pd
import os

WIDE_CSV = "data/eurofxref-hist.csv"
LONG_CSV = "data/silver_long.csv"
PARQUET = "data/silver_local/year=*/*.parquet"
MAX_GAP_DAYS = 10
RUNS = 3

SQL = """
WITH p AS (
  SELECT currency, date, rate,
         lag(rate) OVER w AS prev_rate, lag(date) OVER w AS prev_date
  FROM {src}
  WINDOW w AS (PARTITION BY currency ORDER BY date)
), r AS (
  SELECT currency, year(date) AS yr, ln(rate / prev_rate) AS lr
  FROM p WHERE prev_rate IS NOT NULL AND date - prev_date <= {gap}
)
SELECT currency, yr AS year, count(*) AS n, stddev_samp(lr) * sqrt(252) AS vol
FROM r GROUP BY currency, yr
"""


def pandas_wide_csv():
    df = pd.read_csv(WIDE_CSV, na_values=["N/A"])
    df = df.loc[:, ~df.columns.str.startswith("Unnamed")]
    long = df.melt(id_vars="Date", var_name="currency", value_name="rate")
    long = long.dropna(subset=["rate"])
    long["date"] = pd.to_datetime(long["Date"])
    long = long.sort_values(["currency", "date"])
    g = long.groupby("currency")
    long["lr"] = np.log(long["rate"] / g["rate"].shift(1))
    long["gap"] = (long["date"] - g["date"].shift(1)).dt.days
    long = long[long["gap"].le(MAX_GAP_DAYS)]
    long["year"] = long["date"].dt.year
    out = long.groupby(["currency", "year"])["lr"].agg(["count", "std"])
    out["vol"] = out["std"] * np.sqrt(252)
    return {k: v for k, v in out["vol"].items()}


def duckdb_query(src):
    rows = duckdb.sql(SQL.format(src=src, gap=MAX_GAP_DAYS)).fetchall()
    return {(c, y): v for c, y, n, v in rows}


def timed(label, fn):
    times, result = [], None
    for _ in range(RUNS):
        t0 = time.perf_counter()
        result = fn()
        times.append(time.perf_counter() - t0)
    print(f"{label:<38} best {min(times):.3f}s  (runs: {', '.join(f'{t:.3f}' for t in times)})"
          f"  groups={len(result)}  USD2008={result.get(('USD', 2008)):.6f}")


if __name__ == "__main__":
    if not os.path.exists(LONG_CSV):  # long-format CSV derived from the silver Parquet
        duckdb.sql(
            f"COPY (SELECT date, currency, rate FROM read_parquet('{PARQUET}', "
            f"hive_partitioning=false)) TO '{LONG_CSV}' (HEADER, DELIMITER ',')"
        )
    timed("pandas, wide CSV", pandas_wide_csv)
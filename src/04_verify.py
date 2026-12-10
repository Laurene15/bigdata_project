"""Independent verification: recompute yearly volatility with DuckDB from the bronze CSV
and compare it with the gold table written by Spark."""
import os
import sys

import duckdb

BUCKET = os.environ.get("KUBERNETES_NAMESPACE", "")
BRONZE = os.environ.get("BRONZE_PATH", f"s3://{BUCKET}/bronze/eurofxref/eurofxref-hist.csv")
GOLD = os.environ.get("GOLD_PATH", f"s3://{BUCKET}/gold/volatility_by_currency_year/**/*.parquet")
TOLERANCE = 1e-9
CASES = [("USD", 2008), ("GBP", 2016), ("CHF", 2015), ("ISK", 2018), ("RUB", 2022)]

con = duckdb.connect()
if BRONZE.startswith("s3://") or GOLD.startswith("s3://"):
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        "CREATE SECRET s3_onyxia (TYPE s3, KEY_ID ?, SECRET ?, SESSION_TOKEN ?, "
        "ENDPOINT ?, URL_STYLE 'path', REGION 'us-east-1')",
        [
            os.environ["AWS_ACCESS_KEY_ID"],
            os.environ["AWS_SECRET_ACCESS_KEY"],
            os.environ.get("AWS_SESSION_TOKEN", ""),
            os.environ.get("AWS_S3_ENDPOINT", "minio.lab.sspcloud.fr"),
        ],
    )

# 1. Recompute from the raw CSV, without using any Spark output.
con.execute(f"""
CREATE TABLE expected AS
WITH raw AS (
    SELECT * FROM read_csv('{BRONZE}', header = true, all_varchar = true)
),
long AS (
    UNPIVOT raw ON COLUMNS(lambda c: c <> 'Date' AND c NOT LIKE 'column%')
    INTO NAME currency VALUE rate_raw
),
rates AS (
    SELECT CAST(Date AS DATE) AS date, currency, CAST(trim(rate_raw) AS DOUBLE) AS rate
    FROM long
    WHERE trim(rate_raw) <> 'N/A'
),
returns AS (
    SELECT currency, date,
           ln(rate / lag(rate) OVER w) AS ret,
           date - lag(date) OVER w AS gap_days
    FROM rates
    WINDOW w AS (PARTITION BY currency ORDER BY date)
)
SELECT currency, year(date) AS year,
       count(ret) AS n_returns,
       stddev_samp(ret) * sqrt(252) AS volatility
FROM returns
WHERE ret IS NOT NULL AND gap_days <= 10
GROUP BY currency, year(date)
""")
print(f"DuckDB recomputed {con.execute('SELECT count(*) FROM expected').fetchone()[0]} currency-years")

# 2. Read the gold table written by Spark (column names detected, not assumed).
con.execute(f"CREATE VIEW gold AS SELECT * FROM read_parquet('{GOLD}', hive_partitioning = true)")
cols = [r[0] for r in con.execute("DESCRIBE gold").fetchall()]
vol_col = next(c for c in cols if "vol" in c.lower())
print(f"Gold rows: {con.execute('SELECT count(*) FROM gold').fetchone()[0]}, volatility column: {vol_col}")

# 3. Compare case by case.
failures = 0
for currency, year in CASES:
    exp = con.execute(
        "SELECT volatility, n_returns FROM expected WHERE currency = ? AND year = ?",
        [currency, year]).fetchone()
    got = con.execute(
        f'SELECT "{vol_col}" FROM gold WHERE currency = ? AND CAST(year AS INTEGER) = ?',
        [currency, year]).fetchone()
    if exp is None or got is None:
        print(f"KO  {currency} {year}: missing (duckdb={exp}, gold={got})")
        failures += 1
        continue
    diff = abs(exp[0] - got[0])
    status = "OK" if diff <= TOLERANCE else "KO"
    failures += status == "KO"
    print(f"{status}  {currency} {year}: duckdb={exp[0]:.10f} gold={got[0]:.10f} "
          f"diff={diff:.2e} returns={exp[1]}")

print(f"{len(CASES) - failures}/{len(CASES)} cases match (tolerance {TOLERANCE})")
sys.exit(1 if failures else 0)

# Big Data project: currency volatility against the euro

## Authors

- HU Cindy
- CHAN Laurène

## Prerequisites

- An Onyxia `vscode-pyspark` service (Python 3.14, Spark 4.1.1, aws cli and uv preinstalled).
- Onyxia S3 credentials loaded in the terminal (they are usually injected when the service starts; otherwise copy the script from My Account > Storage connection). The bucket is `$KUBERNETES_NAMESPACE`.
- Python dependencies installed with `uv sync` (pyspark 4.1.1, duckdb, pandas, versions pinned in `uv.lock`).

## Dataset

- Name: Euro foreign exchange reference rates, full history (`eurofxref-hist.csv`).
- URL: https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip
- License: public ECB data, free reuse provided the source is acknowledged (https://www.ecb.europa.eu/services/disclaimer/html/index.en.html).
- Download date: 2026-12-08 (data from 1999-01-04 to 2026-12-07).
- Size: 1,936,989 bytes (1.94 MB), 7,152 rows, 41 currencies.

## Problem statement

Which currencies were the most volatile against the euro, year by year, between 1999 and 2026? We compute the annualized volatility of daily log returns per currency and per year from the ECB reference rates. One result is checked by an independent DuckDB computation.

## S3 paths

Bucket: `user-c-hu-ece` (in general `$KUBERNETES_NAMESPACE`).

| Layer | Path | Format |
|---|---|---|
| Bronze (raw) | `s3://user-c-hu-ece/bronze/eurofxref/eurofxref-hist.csv` | CSV, 1.94 MB |
| Silver | `s3://user-c-hu-ece/silver/eurofxref/` | Parquet partitioned by `year` (date, currency, rate), 222,456 rows |
| Gold | `s3://user-c-hu-ece/gold/volatility_by_currency_year/` | Parquet (currency, year, volatility, ...) TODO: row count |

## Reproduction

```bash
# 1. Clone the repository and install the Python environment
git clone https://github.com/Laurene15/bigdata_project.git
cd bigdata_project
uv sync

# 2. Check that the Onyxia S3 credentials are loaded
echo $KUBERNETES_NAMESPACE $AWS_S3_ENDPOINT

# 3. Download the raw data (not stored in Git)
mkdir -p data
curl -L -o data/eurofxref-hist.zip https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip
unzip -o data/eurofxref-hist.zip -d data/

# 4. Upload the CSV to the bronze layer
bash src/01_upload_bronze.sh

# 5. Bronze to silver, then silver to gold (Spark from the Onyxia image, which includes the S3A connector)
spark-submit src/02_bronze_to_silver.py 2>/dev/null
spark-submit src/03_silver_to_gold.py 2>/dev/null

# 6. Independent verification with DuckDB
uv run python src/04_verify.py
```

Each Spark job takes about one minute and prints its row counts. `2>/dev/null` only hides the Spark logs; remove it to debug.

Restart: every step overwrites its output, so any step can be rerun on its own, in the same order. On an `ExpiredToken` or 403 error, reload the Onyxia S3 credentials (or restart the service) and rerun the failed step.

Execution screenshots are in `evidence/`, numbered in step order (01 to 07).
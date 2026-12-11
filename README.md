# Big Data project: currency volatility against the euro

## Authors

- HU Cindy
- CHAN Laurène

## Prerequisites

- An Onyxia `vscode-pyspark` service (Python 3.14, Spark 4.3.0 from the Onyxia image, aws cli and uv preinstalled).
- Onyxia S3 credentials loaded in the terminal (injected when the service starts; they expire after a few hours, see Restart). The bucket is `$KUBERNETES_NAMESPACE`.
- Python dependencies installed with `uv sync` (duckdb, pandas, versions pinned in `uv.lock`). The Spark jobs use the image's `spark-submit`, which includes the S3A connector.

## Dataset

- Name: Euro foreign exchange reference rates, full history (`eurofxref-hist.csv`).
- URL: https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip
- License: public ECB data, free reuse provided the source is acknowledged (https://www.ecb.europa.eu/services/disclaimer/html/index.en.html).
- Download date: 2026-12-08 (data from 1999-01-04 to 2026-12-07).
- Size: 1,936,989 bytes (1.94 MB), 7,152 rows, 41 currencies.

## Problem statement

Which currencies were the most volatile against the euro, year by year, between 1999 and 2026? We compute the annualized volatility of daily log returns per currency and per year from the ECB reference rates. Five results are checked by an independent DuckDB computation from the raw CSV.

## S3 paths

Bucket: `user-c-hu-ece` (in general `$KUBERNETES_NAMESPACE`).

| Layer | Path | Content |
|---|---|---|
| Bronze (raw) | `s3://user-c-hu-ece/bronze/eurofxref/eurofxref-hist.csv` | CSV, 1.94 MB, 7,152 rows |
| Silver | `s3://user-c-hu-ece/silver/eurofxref/` | Parquet partitioned by `year` (date, currency, rate), 222,456 rows |
| Gold | `s3://user-c-hu-ece/gold/volatility_by_currency_year/` | Parquet (currency, year, n_returns, mean/min/max rate, annualised_volatility), 875 rows |

## Reproduction

```bash
# 1. Clone and install
git clone https://github.com/Laurene15/bigdata_project.git && cd bigdata_project
uv sync

# 2. Check the S3 credentials
echo $KUBERNETES_NAMESPACE $AWS_S3_ENDPOINT

# 3. Download the raw data (not stored in Git)
mkdir -p data
curl -L -o data/eurofxref-hist.zip https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip
unzip -o data/eurofxref-hist.zip -d data/

# 4. Bronze: upload the CSV to S3
bash src/01_upload_bronze.sh

# 5. Silver and gold (Spark, local mode in the pod, about 1 minute each)
spark-submit --master "local[*]" src/02_bronze_to_silver.py 2>/dev/null
spark-submit --master "local[*]" --driver-memory 1g --conf spark.sql.shuffle.partitions=8 src/03_silver_to_gold.py 2>/dev/null

# 6. Independent verification with DuckDB (expects "5/5 cases match")
uv run python src/04_verify.py

# 7. Optional benchmark (pandas vs DuckDB CSV vs DuckDB Parquet)
aws s3 sync s3://$KUBERNETES_NAMESPACE/silver/eurofxref/ data/silver_local/ --exclude "_SUCCESS" --endpoint-url https://$AWS_S3_ENDPOINT
uv run python src/05_benchmark.py

# 8. Optional: run the gold job as a Kubernetes Job (S3 credentials in a Secret, never in Git)
kubectl create secret generic gold-s3-creds --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" --from-literal=AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN" --from-literal=AWS_S3_ENDPOINT="$AWS_S3_ENDPOINT"
kubectl create configmap gold-script --from-file=03_silver_to_gold.py=src/03_silver_to_gold.py
kubectl apply -f k8s/job-gold.yaml && kubectl wait --for=condition=complete job/gold-job --timeout=600s && kubectl logs job/gold-job
```

`2>/dev/null` only hides the Spark logs; remove it to debug.

Restart: every step overwrites its output, so any step can be rerun on its own, in order. On a `403`, `ExpiredToken` or `InvalidAccessKeyId` error, the S3 credentials have expired: restart the Onyxia service (files in `~/work` are kept) and rerun the failed step. If Spark stops with "Spark context stopped while waiting for backend", keep `--master "local[*]"`.

Evidence: `evidence/01` to `07` follow the pipeline steps, `08` and `09` the benchmark, `10` the Kubernetes Job.

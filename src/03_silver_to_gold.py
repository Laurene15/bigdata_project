"""Silver -> Gold: annualised volatility of daily log returns, per currency and year.

Reads  s3a://<namespace>/silver/eurofxref/
Writes s3a://<namespace>/gold/volatility_by_currency_year/ (Parquet, overwrite)

Returns computed across a gap longer than MAX_GAP_DAYS (e.g. a currency that
stopped being published and came back years later) are discarded, otherwise
a single multi-year jump would dominate the volatility of the whole year.

Run with: spark-submit src/03_silver_to_gold.py
"""
import math
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

NAMESPACE = os.environ["KUBERNETES_NAMESPACE"]
ENDPOINT = os.environ["AWS_S3_ENDPOINT"]

SILVER_PATH = f"s3a://{NAMESPACE}/silver/eurofxref/"
GOLD_PATH = f"s3a://{NAMESPACE}/gold/volatility_by_currency_year/"

TRADING_DAYS = 252
MAX_GAP_DAYS = 10


def build_spark() -> SparkSession:
    """Create a Spark session configured for the Onyxia S3 endpoint (S3A)."""
    return (
        SparkSession.builder.appName("03_silver_to_gold")
        .config("spark.hadoop.fs.s3a.endpoint", f"https://{ENDPOINT}")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
        .getOrCreate()
    )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    silver = spark.read.parquet(SILVER_PATH).select(
        F.col("date").cast("date").alias("date"),
        F.col("currency"),
        F.col("rate").cast("double").alias("rate"),
    )
    print(f"Silver rows read: {silver.count()}")

    # Consecutive observations per currency: previous rate, previous date, gap.
    w = Window.partitionBy("currency").orderBy("date")
    pairs = (
        silver.withColumn("prev_rate", F.lag("rate").over(w))
        .withColumn("prev_date", F.lag("date").over(w))
        .filter(F.col("prev_rate").isNotNull())
        .withColumn("gap_days", F.datediff("date", "prev_date"))
        .withColumn("log_return", F.log(F.col("rate") / F.col("prev_rate")))
    )

    n_pairs = pairs.count()
    gaps = pairs.filter(F.col("gap_days") > MAX_GAP_DAYS)
    n_gaps = gaps.count()
    print(f"Consecutive pairs: {n_pairs}, discarded (gap > {MAX_GAP_DAYS} days): {n_gaps}")
    gaps.select(
        "currency", "prev_date", "date", "gap_days", "prev_rate", "rate", "log_return"
    ).orderBy("currency", "date").show(20, truncate=False)

    returns = pairs.filter(F.col("gap_days") <= MAX_GAP_DAYS).withColumn(
        "year", F.year("date")
    )

    gold = (
        returns.groupBy("currency", "year")
        .agg(
            F.count("*").alias("n_returns"),
            F.avg("rate").alias("mean_rate"),
            F.min("rate").alias("min_rate"),
            F.max("rate").alias("max_rate"),
            F.stddev_samp("log_return").alias("daily_std"),
        )
        .withColumn("annualised_volatility", F.col("daily_std") * F.lit(math.sqrt(TRADING_DAYS)))
        .drop("daily_std")
        .orderBy("year", "currency")
    )

    gold.coalesce(1).write.mode("overwrite").parquet(GOLD_PATH)

    result = spark.read.parquet(GOLD_PATH)
    print(f"Gold rows written: {result.count()} -> {GOLD_PATH}")
    print("Top 10 annualised volatilities (currency, year):")
    result.filter(F.col("annualised_volatility").isNotNull()).orderBy(
        F.col("annualised_volatility").desc()
    ).show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()

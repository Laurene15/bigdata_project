"""Silver -> Gold: annualised volatility of daily log returns, per currency and year.

Reads  s3a://<namespace>/silver/eurofxref/
Writes s3a://<namespace>/gold/volatility_by_currency_year/ (Parquet, overwrite)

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
    n_silver = silver.count()
    print(f"Silver rows read: {n_silver}")

    # Daily log return: ln(rate_t / rate_{t-1}), per currency, ordered by date.
    # The window spans year boundaries, so the first trading day of a year
    # uses the last rate of the previous year.
    w = Window.partitionBy("currency").orderBy("date")
    returns = (
        silver.withColumn("prev_rate", F.lag("rate").over(w))
        .withColumn("log_return", F.log(F.col("rate") / F.col("prev_rate")))
        .filter(F.col("log_return").isNotNull())
        .withColumn("year", F.year("date"))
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

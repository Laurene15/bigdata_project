"""Bronze to silver: reshape the ECB wide CSV into a long, typed Parquet table."""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ["KUBERNETES_NAMESPACE"]
ENDPOINT = os.environ.get("AWS_S3_ENDPOINT", "minio.lab.sspcloud.fr")
BRONZE = f"s3a://{BUCKET}/bronze/eurofxref/eurofxref-hist.csv"
SILVER = f"s3a://{BUCKET}/silver/eurofxref/"

spark = (
    SparkSession.builder.appName("bronze_to_silver")
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{ENDPOINT}")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
    .getOrCreate()
)

# Read everything as string: "N/A" values would break type inference.
raw = spark.read.option("header", True).csv(BRONZE)
print(f"Bronze rows: {raw.count()}, columns: {len(raw.columns)}")

# The trailing comma in the file creates an empty column (named _cXX by Spark).
currencies = [c for c in raw.columns if c != "Date" and not c.startswith("_c")]
print(f"Currencies: {len(currencies)}")

long_df = raw.unpivot(["Date"], currencies, "currency", "rate_raw")
total = long_df.count()
na_count = long_df.filter(F.trim("rate_raw") == "N/A").count()
print(f"Long rows: {total}, N/A values: {na_count}")

silver = (
    long_df
    .withColumn("rate", F.when(F.trim("rate_raw") == "N/A", None)
                .otherwise(F.trim("rate_raw")).cast("double"))
    .withColumn("date", F.to_date("Date", "yyyy-MM-dd"))
    .filter(F.col("rate").isNotNull() & F.col("date").isNotNull())
    .select("date", "currency", "rate")
    .dropDuplicates(["date", "currency"])
    .withColumn("year", F.year("date"))
)
print(f"Silver rows: {silver.count()}")
silver.show(5)

silver.write.mode("overwrite").partitionBy("year").parquet(SILVER)
print(f"Written to {SILVER}")
spark.stop()

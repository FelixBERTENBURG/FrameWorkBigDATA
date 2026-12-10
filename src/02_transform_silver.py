import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

BUCKET = os.environ.get("S3_BUCKET", "user-f-bertenburg-ece")
BRONZE_PATH = f"s3a://{BUCKET}/bronze/f1"
SILVER_PATH = f"s3a://{BUCKET}/silver/f1"


def build_spark_session() -> SparkSession:
    endpoint = os.environ["AWS_S3_ENDPOINT"]
    if not endpoint.startswith("http"):
        endpoint = "https://" + endpoint

    builder = (
        SparkSession.builder.master("local[*]")
        .appName("F1-Silver-Cleaning-Audit")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    if os.environ.get("AWS_SESSION_TOKEN"):
        builder = (
            builder
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
        )
    return builder.getOrCreate()


def run_silver_pipeline():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    races_raw = spark.read.option("header", True).csv(f"{BRONZE_PATH}/races.csv")
    results_raw = spark.read.option("header", True).csv(f"{BRONZE_PATH}/results.csv")
    drivers_raw = spark.read.option("header", True).csv(f"{BRONZE_PATH}/drivers.csv")
    quali_raw = spark.read.option("header", True).csv(f"{BRONZE_PATH}/qualifying.csv")

    print("=== AUDIT QUALITÉ DES DONNÉES (BRONZE) ===")
    total_rows = results_raw.count()
    null_pos = results_raw.filter(F.col("position") == "\\N").count()
    pit_starts = results_raw.filter(F.col("grid") == "0").count()
    null_q3 = quali_raw.filter(F.col("q3") == "\\N").count()

    print(f"Total lignes results.csv           : {total_rows}")
    print(f"Abandons / non-classés ('\\N')     : {null_pos}")
    print(f"Départs voie des stands (grid=0) : {pit_starts}")
    print(f"Temps Q3 manquants ('\\N')        : {null_q3}")

    races = races_raw.select(
        F.col("raceId").cast(IntegerType()),
        F.col("year").cast(IntegerType()),
        F.col("name").alias("gp_name"),
    )

    results = (
        results_raw
        .replace("\\N", None)
        .select(
            F.col("raceId").cast(IntegerType()),
            F.col("driverId").cast(IntegerType()),
            F.col("grid").cast(IntegerType()),
            F.col("positionOrder").cast(IntegerType()),
            F.col("points").cast(DoubleType()),
        )
    )

    drivers = drivers_raw.select(
        F.col("driverId").cast(IntegerType()),
        F.concat_ws(" ", F.col("forename"), F.col("surname")).alias("driver_name"),
    )

    quali = (
        quali_raw
        .replace("\\N", None)
        .select(
            F.col("raceId").cast(IntegerType()),
            F.col("driverId").cast(IntegerType()),
            F.col("position").cast(IntegerType()).alias("quali_pos"),
        )
    )

    pole_penalties = (
        quali.filter(F.col("quali_pos") == 1)
        .join(results, ["raceId", "driverId"], "inner")
        .filter(F.col("grid") > 1)
        .count()
    )
    print(f"Polemen pénalisés (grid > 1)     : {pole_penalties}")

    races.write.mode("overwrite").parquet(f"{SILVER_PATH}/races")
    results.write.mode("overwrite").parquet(f"{SILVER_PATH}/results")
    drivers.write.mode("overwrite").parquet(f"{SILVER_PATH}/drivers")
    quali.write.mode("overwrite").parquet(f"{SILVER_PATH}/qualifying")
    print(f"[OK] Tables nettoyées écrites en Parquet dans {SILVER_PATH}")

    spark.stop()


if __name__ == "__main__":
    run_silver_pipeline()

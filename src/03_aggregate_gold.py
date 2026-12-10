import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ.get("S3_BUCKET", "user-f-bertenburg-ece")
SILVER_PATH = f"s3a://{BUCKET}/silver/f1"
GOLD_PATH = f"s3a://{BUCKET}/gold/f1_pole_conversion"


def build_spark_session() -> SparkSession:
    endpoint = os.environ["AWS_S3_ENDPOINT"]
    if not endpoint.startswith("http"):
        endpoint = "https://" + endpoint

    builder = (
        SparkSession.builder.master("local[*]")
        .appName("F1-Gold-Pole-Conversion")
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


def run_gold_pipeline():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    races = spark.read.parquet(f"{SILVER_PATH}/races")
    results = spark.read.parquet(f"{SILVER_PATH}/results")

    pole_starts = (
        results.filter(F.col("grid") == 1)
        .join(races, "raceId", "inner")
        .withColumn(
            "era",
            F.when(F.col("year") <= 1982, "1_1950-1982_Classic")
            .when(F.col("year") <= 1993, "2_1983-1993_Turbo_Active")
            .when(F.col("year") <= 2008, "3_1994-2008_V10_V8_Refuel")
            .when(F.col("year") <= 2013, "4_2009-2013_KERS_DRS")
            .when(F.col("year") <= 2021, "5_2014-2021_Hybrid_V6")
            .otherwise("6_2022-Present_GroundEffect"),
        )
    )

    gold_df = (
        pole_starts.groupBy("era")
        .agg(
            F.count("*").alias("total_races"),
            F.sum(F.when(F.col("positionOrder") == 1, 1).otherwise(0)).alias("pole_wins"),
            F.round(
                F.avg(F.when(F.col("positionOrder") == 1, 100.0).otherwise(0.0)), 2
            ).alias("pole_to_win_pct"),
            F.round(F.avg("positionOrder"), 2).alias("avg_finish_pos"),
        )
        .orderBy("era")
    )

    print("\n=== RÉSULTATS GOLD : CONVERSION POLE -> VICTOIRE PAR ÈRE ===")
    gold_df.show(truncate=False)

    gold_df.coalesce(1).write.mode("overwrite").parquet(f"{GOLD_PATH}/parquet")
    gold_df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{GOLD_PATH}/csv")
    print(f"[OK] Dataset final écrit dans {GOLD_PATH}")

    spark.stop()


if __name__ == "__main__":
    run_gold_pipeline()

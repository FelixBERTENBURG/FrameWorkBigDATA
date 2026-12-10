"""
04 - Vérification indépendante des résultats.

Recalcule le classement pilotes de la saison 2020 à partir de la couche Silver
(somme de results.points par pilote) et le compare au chiffre officiel publié
par la FIA : Lewis Hamilton champion avec 347 points.

Note : le dataset Ergast ne contient pas driver_standings dans notre Bronze,
on somme donc les points course par course. Dans Ergast, results.points inclut
déjà le point bonus du meilleur tour (en vigueur 2019-2024), le total doit
donc correspondre exactement au classement officiel.
"""
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ.get("S3_BUCKET", "user-f-bertenburg-ece")
SILVER_PATH = f"s3a://{BUCKET}/silver/f1"

SEASON = 2020
EXPECTED_DRIVER = "Lewis Hamilton"
EXPECTED_POINTS = 347.0  # Source : classement officiel FIA 2020


def build_spark_session() -> SparkSession:
    endpoint = os.environ["AWS_S3_ENDPOINT"]
    if not endpoint.startswith("http"):
        endpoint = "https://" + endpoint

    builder = (
        SparkSession.builder.master("local[*]")
        .appName("F1-Verify-Results")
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


def run_verification() -> bool:
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    races = spark.read.parquet(f"{SILVER_PATH}/races")
    results = spark.read.parquet(f"{SILVER_PATH}/results")
    drivers = spark.read.parquet(f"{SILVER_PATH}/drivers")

    season_races = races.filter(F.col("year") == SEASON)
    nb_races = season_races.count()

    standings = (
        results.join(season_races, "raceId", "inner")
        .join(drivers, "driverId", "inner")
        .groupBy("driver_name")
        .agg(
            F.sum("points").alias("total_points"),
            F.sum(F.when(F.col("positionOrder") == 1, 1).otherwise(0)).alias("wins"),
        )
        .orderBy(F.desc("total_points"), F.desc("wins"))
    )

    top5 = standings.limit(5).collect()

    print(f"\n=== VÉRIFICATION : CLASSEMENT PILOTES SAISON {SEASON} (TOP 5) ===")
    print(f"Grands Prix trouvés dans la couche Silver : {nb_races}")
    print(f"{'Pos':<4} {'Pilote':<22} {'Points':>8} {'Victoires':>10}")
    for i, row in enumerate(top5, start=1):
        print(f"{i:<4} {row['driver_name']:<22} {row['total_points']:>8.1f} {row['wins']:>10}")

    spark.stop()

    if not top5:
        print(f"\n[ÉCHEC] Aucune donnée pour la saison {SEASON} dans {SILVER_PATH}")
        return False

    leader = top5[0]
    leader_name = leader["driver_name"]
    leader_points = float(leader["total_points"])

    print(f"\nRéférence publiée (FIA {SEASON}) : {EXPECTED_DRIVER} = {EXPECTED_POINTS} pts")
    if leader_name == EXPECTED_DRIVER and abs(leader_points - EXPECTED_POINTS) < 1e-6:
        print(f"[SUCCÈS] Vérification validée : {leader_name} = {leader_points} pts")
        return True

    print(
        f"[ÉCHEC] Vérification invalide : calculé {leader_name} = {leader_points} pts, "
        f"attendu {EXPECTED_DRIVER} = {EXPECTED_POINTS} pts"
    )
    return False


if __name__ == "__main__":
    sys.exit(0 if run_verification() else 1)

"""
05 - Benchmark PySpark vs DuckDB.

Exécute la même agrégation Gold (conversion pole -> victoire par ère) avec deux
moteurs, sur les mêmes fichiers Parquet de la couche Silver stockés sur S3 :
  - PySpark (local[*], lecture s3a://)
  - DuckDB (in-process, lecture s3:// via l'extension httpfs)

Chaque moteur est exécuté N_RUNS fois ; on affiche le temps de chaque run,
le meilleur et la moyenne. Le démarrage de la JVM Spark est mesuré à part.  
"""
import os
import time

import duckdb
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ.get("S3_BUCKET", "user-f-bertenburg-ece")
SPARK_SILVER = f"s3a://{BUCKET}/silver/f1"
DUCK_SILVER = f"s3://{BUCKET}/silver/f1"
N_RUNS = int(os.environ.get("BENCH_RUNS", "3"))


# ---------------------------------------------------------------- PySpark ---
def build_spark_session() -> SparkSession:
    endpoint = os.environ["AWS_S3_ENDPOINT"]
    if not endpoint.startswith("http"):
        endpoint = "https://" + endpoint

    builder = (
        SparkSession.builder.master("local[*]")
        .appName("F1-Benchmark-PySpark")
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


def spark_gold(spark: SparkSession):
    races = spark.read.parquet(f"{SPARK_SILVER}/races")
    results = spark.read.parquet(f"{SPARK_SILVER}/results")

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
    gold = (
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
    return [tuple(r) for r in gold.collect()]  # collect() force l'exécution


# ----------------------------------------------------------------- DuckDB ---
DUCK_GOLD_SQL = f"""
WITH pole_starts AS (
    SELECT r.positionOrder,
           CASE
               WHEN ra.year <= 1982 THEN '1_1950-1982_Classic'
               WHEN ra.year <= 1993 THEN '2_1983-1993_Turbo_Active'
               WHEN ra.year <= 2008 THEN '3_1994-2008_V10_V8_Refuel'
               WHEN ra.year <= 2013 THEN '4_2009-2013_KERS_DRS'
               WHEN ra.year <= 2021 THEN '5_2014-2021_Hybrid_V6'
               ELSE '6_2022-Present_GroundEffect'
           END AS era
    FROM read_parquet('{DUCK_SILVER}/results/*.parquet') r
    JOIN read_parquet('{DUCK_SILVER}/races/*.parquet') ra USING (raceId)
    WHERE r.grid = 1
)
SELECT era,
       COUNT(*)                                                    AS total_races,
       SUM(CASE WHEN positionOrder = 1 THEN 1 ELSE 0 END)          AS pole_wins,
       ROUND(AVG(CASE WHEN positionOrder = 1 THEN 100.0 ELSE 0.0 END), 2) AS pole_to_win_pct,
       ROUND(AVG(positionOrder), 2)                                AS avg_finish_pos
FROM pole_starts
GROUP BY era
ORDER BY era
"""


def build_duckdb_connection() -> duckdb.DuckDBPyConnection:
    endpoint = os.environ["AWS_S3_ENDPOINT"]
    use_ssl = not endpoint.startswith("http://")
    endpoint = endpoint.replace("https://", "").replace("http://", "")

    def q(v: str) -> str:  # échappe les quotes pour le SQL
        return "'" + v.replace("'", "''") + "'"

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        CREATE OR REPLACE SECRET onyxia_s3 (
            TYPE s3,
            KEY_ID {q(os.environ["AWS_ACCESS_KEY_ID"])},
            SECRET {q(os.environ["AWS_SECRET_ACCESS_KEY"])},
            SESSION_TOKEN {q(os.environ.get("AWS_SESSION_TOKEN", ""))},
            ENDPOINT {q(endpoint)},
            REGION {q(os.environ.get("AWS_DEFAULT_REGION", "us-east-1"))},
            URL_STYLE 'path',
            USE_SSL {str(use_ssl).lower()}
        )
    """)
    return con


def duckdb_gold(con: duckdb.DuckDBPyConnection):
    return con.execute(DUCK_GOLD_SQL).fetchall()


# -------------------------------------------------------------- Benchmark ---
def time_runs(label, fn):
    timings = []
    result = None
    for i in range(1, N_RUNS + 1):
        t0 = time.perf_counter()
        result = fn()
        dt = time.perf_counter() - t0
        timings.append(dt)
        print(f"  [{label}] run {i}/{N_RUNS} : {dt:.3f} s")
    return result, timings


def run_benchmark():
    print(f"=== BENCHMARK GOLD : PySpark vs DuckDB ({N_RUNS} runs chacun) ===")
    print(f"Source : couche Silver Parquet sur s3://{BUCKET}/silver/f1\n")

    # --- PySpark
    t0 = time.perf_counter()
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    spark_startup = time.perf_counter() - t0
    print(f"[PySpark] Démarrage SparkSession (JVM) : {spark_startup:.3f} s")
    spark_rows, spark_times = time_runs("PySpark", lambda: spark_gold(spark))
    spark.stop()

    # --- DuckDB
    t0 = time.perf_counter()
    con = build_duckdb_connection()
    duck_startup = time.perf_counter() - t0
    print(f"\n[DuckDB] Connexion + chargement httpfs  : {duck_startup:.3f} s")
    duck_rows, duck_times = time_runs("DuckDB", lambda: duckdb_gold(con))
    con.close()

    # --- Cohérence des résultats
    def norm(rows):
        return [(r[0], int(r[1]), int(r[2]), round(float(r[3]), 2), round(float(r[4]), 2))
                for r in rows]

    print("\n=== RÉSULTAT GOLD (DuckDB) ===")
    print(f"{'Ère':<30} {'Courses':>8} {'Victoires':>10} {'% conv.':>8} {'Pos. moy.':>10}")
    for era, n, w, pct, pos in norm(duck_rows):
        print(f"{era:<30} {n:>8} {w:>10} {pct:>8.2f} {pos:>10.2f}")

    same = norm(spark_rows) == norm(duck_rows)
    print(f"\nRésultats identiques entre les deux moteurs : {'OUI' if same else 'NON'}")

    # --- Tableau récapitulatif
    s_best, s_avg = min(spark_times), sum(spark_times) / len(spark_times)
    d_best, d_avg = min(duck_times), sum(duck_times) / len(duck_times)
    print("\n=== TEMPS D'EXÉCUTION DE L'AGRÉGATION GOLD ===")
    print(f"{'Moteur':<10} {'Démarrage':>11} {'Meilleur':>10} {'Moyenne':>10}")
    print(f"{'PySpark':<10} {spark_startup:>10.3f}s {s_best:>9.3f}s {s_avg:>9.3f}s")
    print(f"{'DuckDB':<10} {duck_startup:>10.3f}s {d_best:>9.3f}s {d_avg:>9.3f}s")
    faster = "DuckDB" if d_avg < s_avg else "PySpark"
    ratio = max(s_avg, d_avg) / min(s_avg, d_avg)
    print(f"\n[OK] {faster} est {ratio:.1f}x plus rapide (moyenne, hors démarrage)")


if __name__ == "__main__":
    run_benchmark()

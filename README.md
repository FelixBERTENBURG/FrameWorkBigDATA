# F1 Pole-to-Win Conversion — Big Data Pipeline

ECE Big Data Frameworks project (2026). Question: **how often does pole position turn into a race win, in each Formula 1 regulation era?** We answer it with a medallion pipeline (Bronze → Silver → Gold) on S3 object storage, processed with PySpark on Onyxia, then verify the data and benchmark PySpark against DuckDB.

## Architecture

```
F1 CSV dump ──► Bronze (raw CSV) ──► Silver (typed Parquet) ──► Gold (KPIs by era)
                 s3://$S3_BUCKET/      s3://$S3_BUCKET/          s3://$S3_BUCKET/
                 bronze/f1/            silver/f1/                gold/f1_pole_conversion/
                                            │
                                            ├──► 04 verification (2020 standings)
                                            └──► 05 benchmark (PySpark vs DuckDB)
```

| Step | Script | What it does |
|---|---|---|
| Bronze | `01_ingest_bronze.py` | Downloads `races`, `results`, `drivers`, `qualifying` CSVs and uploads them unchanged to S3 (boto3) |
| Silver | `02_transform_silver.py` | Quality audit (DNFs, pit-lane starts, missing Q3, penalised polemen), `\N` → null, typed columns, Parquet |
| Gold | `03_aggregate_gold.py` | Keeps grid = 1 starts, maps seasons to regulation eras, computes `pole_wins`, `pole_to_win_pct`, `avg_finish_pos` (Parquet + CSV) |
| Check | `04_verify_results.py` | Rebuilds the 2020 drivers' standings from Silver and compares with the official FIA result |
| Bench | `05_benchmark.py` | Runs the same Gold aggregation with PySpark and DuckDB on the Silver Parquet files |

Spark runs in `local[*]` mode inside the Onyxia service and reads S3 (MinIO) through `s3a://`; DuckDB reads it through its `httpfs` extension.

## How to run

On an Onyxia **VSCode-PySpark** (or Jupyter-PySpark) service, which injects the S3 credentials (`AWS_S3_ENDPOINT`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`):

```bash
git clone https://github.com/FelixBERTENBURG/FrameWorkBigDATA.git && cd FrameWorkBigDATA
pip install -r requirements.txt
export S3_BUCKET=user-<your-onyxia-username>   # your personal Onyxia bucket
./src/run_all.sh                                # steps 01 → 05, stops at the first error
./src/run_all.sh 04 05                          # or only some steps
BENCH_RUNS=5 python3 src/05_benchmark.py        # benchmark with more runs (default 3)
```

`run_all.sh` refuses to start if `S3_BUCKET` or the AWS variables are missing.

## Results

| Era | Pole starts | Pole wins | Pole → win | Avg. finish |
|---|---|---|---|---|
| 1950–1982 Classic | 384 | 132 | 34.38 % | 7.13 |
| 1983–1993 Turbo / Active | 175 | 72 | 41.14 % | 6.55 |
| 1994–2008 V10 / V8 / Refuel | 255 | 112 | 43.92 % | 5.43 |
| 2009–2013 KERS / DRS | 94 | 46 | 48.94 % | 3.95 |
| 2014–2021 Hybrid V6 | 151 | 79 | 52.32 % | 3.29 |

Pole position has become steadily more decisive: from about 1 win in 3 in the early decades to more than 1 in 2 in the hybrid era. The 2022+ ground-effect era is defined in the code but has no rows, because our source dump stops at the 2021 season.

## Verification

`04_verify_results.py` sums race points per driver for 2020 from the Silver layer. It finds 17 Grands Prix and **Lewis Hamilton = 347 pts with 11 wins**, matching the official FIA standings (Bottas 223, Verstappen 214 follow). The script exits with code 1 on a mismatch, which stops `run_all.sh`.

## Benchmark: PySpark vs DuckDB

Same Gold query, same Silver Parquet files on S3, 3 runs each (`evidence/04_benchmark.png`):

| Engine | Startup | Best run | Mean run |
|---|---|---|---|
| PySpark (`local[*]`) | 12.645 s | 2.607 s | 6.597 s |
| DuckDB (in-process) | 0.213 s | 0.051 s | 0.076 s |

Both engines return identical results. DuckDB is **~87× faster** on the mean (startup excluded). At this scale (a few MB) Spark's JVM, task scheduling and shuffle overhead dominate, while DuckDB runs a vectorised query in a single process. Spark only pays off when data no longer fits on one machine or when running on a real cluster.

## Repository layout

```
src/        01–05 pipeline scripts + run_all.sh
evidence/   01_s3_bronze.png, 02_verification.png, 03_s3_gold.png, 04_benchmark.png
k8s/        reserved for Kubernetes manifests (empty for now)
requirements.txt   pyspark, boto3, duckdb
```

## Authors

- **Félix Bertenburg**: ingestion (Bronze), Silver cleaning and audit, Gold aggregation
- **Léo-Pol Bernard-Chaussée**: verification, benchmark, orchestration (`run_all.sh`), documentation
EOF

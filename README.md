# F1 Pole-to-Win Conversion — Big Data Pipeline

ECE Big Data Frameworks project (2026). We measure **how often pole position turns into a race win** in each Formula 1 regulation era (1950 → today), using a medallion pipeline on S3 and PySpark, deployed on Onyxia.

## Architecture

```
Jolpica-F1 CSV dump ──► Bronze (raw CSV) ──► Silver (typed Parquet) ──► Gold (KPIs by era)
                         s3://$S3_BUCKET/      s3://$S3_BUCKET/          s3://$S3_BUCKET/
                         bronze/f1/            silver/f1/                gold/f1_pole_conversion/
```

| Layer | Script | What it does |
|---|---|---|
| Bronze | `01_ingest_bronze.py` | Downloads `races`, `results`, `drivers`, `qualifying` CSVs and uploads them unchanged to S3 (boto3) |
| Silver | `02_transform_silver.py` | Data-quality audit (DNFs, pit-lane starts, missing Q3, penalised polemen), `\N` → null, typed columns, Parquet |
| Gold | `03_aggregate_gold.py` | Filters grid = 1, maps each season to one of 6 eras, computes `pole_wins`, `pole_to_win_pct`, `avg_finish_pos` (Parquet + CSV) |

Storage is S3-compatible object storage (MinIO on Onyxia), read by Spark through `s3a://`.

## How to run

On an Onyxia **Jupyter-PySpark** or **VSCode-PySpark** service (S3 credentials are injected automatically):

```bash
git clone https://github.com/FelixBERTENBURG/FrameWorkBigDATA.git && cd FrameWorkBigDATA
pip install -r requirements.txt
export S3_BUCKET=<your-onyxia-bucket>      # e.g. user-jdoe
./src/run_all.sh                           # all steps, or e.g. ./src/run_all.sh 02 03
```

Required env vars: `S3_BUCKET`, `AWS_S3_ENDPOINT`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (+ `AWS_SESSION_TOKEN` for temporary credentials). `run_all.sh` stops at the first error.

## Repository layout

```
src/        pipeline steps 01–05 + run_all.sh
evidence/   screenshots of the S3 buckets after each step
k8s/        Kubernetes manifests
requirements.txt
```

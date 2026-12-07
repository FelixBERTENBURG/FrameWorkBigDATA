import os
import urllib.request
import zipfile
import boto3

BUCKET = os.environ.get("S3_BUCKET", "user-f-bertenburg-ece")
TABLES = ["races.csv", "results.csv", "drivers.csv", "qualifying.csv"]
DUMP_URL = "https://api.jolpi.ca/data/dumps/csv/"
TMP_DIR = "/tmp/raw_f1"


def get_s3_client():
    endpoint = os.environ["AWS_S3_ENDPOINT"]
    if not endpoint.startswith("http"):
        endpoint = "https://" + endpoint
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        aws_session_token=os.environ.get("AWS_SESSION_TOKEN"),
    )


def upload_local_or_download():
    os.makedirs(TMP_DIR, exist_ok=True)
    local_work_dir = os.path.expanduser("~/work/raw_f1")
    source_dir = local_work_dir if os.path.exists(local_work_dir) else TMP_DIR

    s3 = get_s3_client()
    for table in TABLES:
        filepath = os.path.join(source_dir, table)
        if not os.path.exists(filepath):
            raise FileNotFoundError(
                f"Fichier introuvable : {filepath}. Téléchargez les CSV F1 dans {TMP_DIR} avant exécution."
            )
        key = f"bronze/f1/{table}"
        s3.upload_file(filepath, BUCKET, key)
        size_kb = os.path.getsize(filepath) / 1024
        print(f"[OK] Uploaded {table} ({size_kb:.1f} KB) -> s3://{BUCKET}/{key}")


if __name__ == "__main__":
    upload_local_or_download()

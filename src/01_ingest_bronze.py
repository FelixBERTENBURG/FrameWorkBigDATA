import os
import re
import urllib.request
import zipfile
import boto3

BUCKET = os.environ.get("S3_BUCKET", "user-f-bertenburg-ece")
TABLES = ["races.csv", "results.csv", "drivers.csv", "qualifying.csv"]
DUMP_PAGE_URL = "https://api.jolpi.ca/data/dumps/csv/"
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


def ensure_local_files() -> str:
    local_work_dir = os.path.expanduser("~/work/raw_f1")
    if all(os.path.exists(os.path.join(local_work_dir, t)) for t in TABLES):
        return local_work_dir

    os.makedirs(TMP_DIR, exist_ok=True)
    if not all(os.path.exists(os.path.join(TMP_DIR, t)) for t in TABLES):
        html = urllib.request.urlopen(DUMP_PAGE_URL).read().decode("utf-8")
        match = re.search(r'https://[^"]+\.zip', html)
        if not match:
            raise RuntimeError("Impossible de trouver le lien ZIP sur Jolpica-F1.")
        zip_path = os.path.join(TMP_DIR, "f1db_csv.zip")
        urllib.request.urlretrieve(match.group(0), zip_path)
        with zipfile.ZipFile(zip_path, "r") as zf:
            for table in TABLES:
                zf.extract(table, TMP_DIR)
    return TMP_DIR


def upload_to_bronze():
    source_dir = ensure_local_files()
    s3 = get_s3_client()
    for table in TABLES:
        filepath = os.path.join(source_dir, table)
        key = f"bronze/f1/{table}"
        s3.upload_file(filepath, BUCKET, key)
        size_kb = os.path.getsize(filepath) / 1024
        print(f"[OK] Uploaded {table} ({size_kb:.1f} KB) -> s3://{BUCKET}/{key}")


if __name__ == "__main__":
    upload_to_bronze()

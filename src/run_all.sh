#!/usr/bin/env bash
# Run the full F1 medallion pipeline (Bronze -> Silver -> Gold -> checks -> benchmark).
# Usage: ./src/run_all.sh            # run steps 01 to 05
#        ./src/run_all.sh 02 03      # run only the listed steps
set -euo pipefail

: "${S3_BUCKET:?S3_BUCKET is not set (e.g. export S3_BUCKET=user-<name>)}"
for var in AWS_S3_ENDPOINT AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY; do
  [[ -n "${!var:-}" ]] || { echo "[ERROR] $var is not set" >&2; exit 1; }
done

SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON="${PYTHON:-python3}"
STEPS=("$@")
[[ ${#STEPS[@]} -gt 0 ]] || STEPS=(01 02 03 04 05)

echo "[INFO] Bucket: s3://${S3_BUCKET} | steps: ${STEPS[*]}"
for step in "${STEPS[@]}"; do
  script=$(ls "${SRC_DIR}/${step}"_*.py 2>/dev/null | head -n1 || true)
  [[ -n "$script" ]] || { echo "[ERROR] No script found for step ${step}" >&2; exit 1; }
  echo "===== [${step}] $(basename "$script") ====="
  start=$(date +%s)
  "$PYTHON" "$script"
  echo "[OK] step ${step} done in $(( $(date +%s) - start ))s"
done
echo "[DONE] Pipeline finished."

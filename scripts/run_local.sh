#!/usr/bin/env bash
# Generate N days, clean each with Spark, then build the dbt project.
#   scripts/run_local.sh 2026-01-01 14
set -euo pipefail
START="${1:-2026-01-01}"
DAYS="${2:-14}"
cd "$(dirname "$0")/.."

python -m tripwh.generate --out data/raw --start "$START" --days "$DAYS" >/dev/null
for i in $(seq 0 $((DAYS - 1))); do
  ds="$(python -c "from datetime import date, timedelta; print(date.fromisoformat('$START') + timedelta(days=$i))")"
  python -m tripwh.spark_job \
    --input "data/raw/dt=$ds" --output data/clean \
    --rejects "data/rejected/dt=$ds" --stats "data/stats/$ds.json" >/dev/null 2>&1
  echo "cleaned $ds"
done

cd dbt
dbt build --profiles-dir . --project-dir .

#!/usr/bin/env bash
# Spark konteynerinde bir job başlatır.
#   scripts/submit.sh jobs/uc1_job.py --mode bounded --run-id bnd-001 ...
# Paralellik: PAR=4 scripts/submit.sh ...   (performans deneyi için 1, 2, 4)
set -euo pipefail
cd "$(dirname "$0")/.."
PAR="${PAR:-4}"
exec docker compose exec -T spark /opt/spark/bin/spark-submit \
  --master "local[${PAR}]" \
  --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1" \
  --conf spark.jars.ivy=/home/spark/.ivy2 \
  --conf spark.driver.memory="${DRIVER_MEM:-3g}" \
  --conf spark.ui.showConsoleProgress=false \
  "$@"

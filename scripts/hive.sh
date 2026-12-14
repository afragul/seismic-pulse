#!/usr/bin/env bash
# Hive yardımcıları (HiveServer2 konteyneri içinde beeline çalıştırır).
#   scripts/hive.sh init            # kontrat + ek tabloları oluştur (bir kez)
#   scripts/hive.sh repair          # yeni partition'ları kaydet (MSCK REPAIR TABLE)
#   scripts/hive.sh sql "SELECT ..."
set -euo pipefail
cd "$(dirname "$0")/.."
BEELINE=(docker compose exec -T hiveserver2 beeline -u jdbc:hive2://localhost:10000/ --silent=true --outputformat=table)
TABLES="triggers_avro candidates_avro station_health_avro predictions_avro region_profiles_pq
        late_chunks_avro triggers_pq station_health_pq late_chunks_pq p3s_features_avro p3s_features_pq
        candidates_pq predictions_pq uc2_stats_avro region_profiles_avro uc3_stats_avro uc3_stats_pq ml_training_sets_pq model_registry_pq ml_labels_pq ml_evaluation_pq"

case "${1:-}" in
  init)
    docker compose exec -T namenode hdfs dfs -mkdir -p /seismic/live /seismic/bounded /checkpoints
    "${BEELINE[@]}" -f /contract/contract.hql || true          # kurs DDL'i (konteynere /contract olarak bağlı)
    "${BEELINE[@]}" -e "$(cat hive/extra_tables.hql)"
    ;;
  repair)
    for t in $TABLES; do "${BEELINE[@]}" -e "MSCK REPAIR TABLE $t;" >/dev/null 2>&1 || echo "atlandı: $t"; done
    echo "partition'lar güncellendi"
    ;;
  sql)
    shift; "${BEELINE[@]}" -e "$*"
    ;;
  *) echo "kullanım: $0 init | repair | sql \"...\""; exit 1 ;;
esac

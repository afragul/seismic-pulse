#!/usr/bin/env bash
# Hive yardımcıları (HiveServer2 konteyneri içinde beeline çalıştırır).
#   scripts/hive.sh init            # kontrat + ek tabloları oluştur (bir kez)
#   scripts/hive.sh repair          # yeni partition'ları kaydet (MSCK REPAIR TABLE)
#   scripts/hive.sh evolve          # predictions tablolarına alert_tier alanını ekle (Deney 3, init'ten sonra)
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
  evolve)
    # Aynı tablo, yeni okuyucu şeması: veri dosyalarına dokunulmaz, alanı olmayan eski Avro dosyaları varsayılanı alır.
    docker compose exec -T namenode hdfs dfs -mkdir -p /seismic/schemas
    docker compose exec -T namenode hdfs dfs -put -f - /seismic/schemas/predictions_avro_v2.avsc < config/avro/predictions_avro_v2.avsc
    "${BEELINE[@]}" -e "ALTER TABLE predictions_avro SET TBLPROPERTIES ('avro.schema.url'='hdfs://namenode:8020/seismic/schemas/predictions_avro_v2.avsc');"
    # Parquet'te varsayılan yoktur: eski dosyalar NULL okunur, sorguda COALESCE(alert_tier, 'STANDARD') kullan.
    if "${BEELINE[@]}" -e "DESCRIBE predictions_pq;" | grep -q alert_tier; then
      echo "predictions_pq: alert_tier zaten var"
    else
      "${BEELINE[@]}" -e "ALTER TABLE predictions_pq ADD COLUMNS (alert_tier STRING) CASCADE;"
    fi
    ;;
  sql)
    shift; "${BEELINE[@]}" -e "$*"
    ;;
  *) echo "kullanım: $0 init | repair | evolve | sql \"...\""; exit 1 ;;
esac

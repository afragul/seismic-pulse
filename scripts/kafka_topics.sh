#!/usr/bin/env bash
# Kafka topic kurulumu (KRaft, tek broker). Kaynak topic'leri producer'lar da oluşturur; burada açıkça
# ve aynı ayarlarla oluşturuyoruz. Türetilmiş topic'ler bizim tasarımımız.
#   scripts/kafka_topics.sh create      # eksik olanları oluştur
#   scripts/kafka_topics.sh list        # topic'ler ve mesaj sayıları
#   scripts/kafka_topics.sh delete X    # bir topic'i sil (deneme topic'leri için)
set -euo pipefail
cd "$(dirname "$0")/.."
K=(docker compose exec -T kafka /opt/kafka/bin)
BS=localhost:9092

# ad:partition  (retention sınırsız: replay set Kafka'da proje boyunca kalır)
TOPICS=(
  "seis.waveform.chunks:12"   # kaynak (sabit): SEED id anahtarı, 2 s parçalar
  "seis.catalog.feed:1"       # kaynak (sabit): katalog yayınları, revizyonlar, slot tick'leri
  "seis.triggers.v1:1"        # UC1 -> UC2: tetik + p3s + heartbeat (düşük hacim; tek partition = tek sıra)
  "seis.triggers.v2:1"        # v2 kuralı (reprocessing deneyi)
  "seis.candidates.v1:1"      # UC2 -> izleme/demo: aday durum geçişleri
  "seis.predictions:1"        # UC3/UC4 tahminleri
)

case "${1:-}" in
  create)
    for t in "${TOPICS[@]}"; do
      name=${t%%:*}; parts=${t##*:}
      "${K[@]}/kafka-topics.sh" --bootstrap-server $BS --create --if-not-exists --topic "$name" \
        --partitions "$parts" --replication-factor 1 --config retention.ms=-1 2>&1 | grep -v "^WARNING" || true
    done
    ;;
  list)
    for name in $("${K[@]}/kafka-topics.sh" --bootstrap-server $BS --list); do
      n=$("${K[@]}/kafka-get-offsets.sh" --bootstrap-server $BS --topic "$name" 2>/dev/null | awk -F: '{s+=$3} END {print s+0}')
      printf "%-28s %12s mesaj\n" "$name" "$n"
    done
    ;;
  delete)
    "${K[@]}/kafka-topics.sh" --bootstrap-server $BS --delete --topic "$2"
    ;;
  *) echo "kullanım: $0 create | list | delete <topic>"; exit 1 ;;
esac

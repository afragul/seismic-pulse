# Teknoloji spike'ı — Track A (PySpark 4.0.1)

Tarih: 2026-12-12. Veri: kursun UC1 sıralama fixture'ı (CI.CLC..HHZ, 2019-07-16 20:14–20:20 UTC,
M4.47 olayı, 360 parça) + yapay "sessiz" istasyon CI.QUIET..HHZ (aynı sinyalin ilk 2 dakikası, sonra susar).
Heartbeat'ler her olay-saniyesinde 12 partition'ın hepsine yazılır (gerçek producer gibi).

Tekrar üretmek için:
```bash
docker compose up -d --build && scripts/hive.sh init
python scripts/spike_produce.py --topic spike.chunks
scripts/submit.sh jobs/uc1_job.py --mode bounded --run-id spike-bnd-3 --topic spike.chunks
scripts/submit.sh jobs/uc1_job.py --mode live --run-id spike-live-1 --topic spike.chunks --triggers-topic spike.triggers
# (live'ı birkaç batch sonra durdur)
scripts/hive.sh repair && scripts/hive.sh sql "SELECT * FROM triggers_avro"
```

| Kanıtlanacak | Sonuç |
|---|---|
| Keyed state | `transformWithStateInPandas`, `seed_id` başına `ValueState` (pulse.uc1.Channel'ın JSON'u: filtre + STA/LTA durumu, yeniden sıralama tamponu, dakikalık sağlık sayaçları). CLC tetikleri fixture'ın beklenen değerleriyle birebir aynı (ON 1563308138128, OFF 1563308142968). |
| Sessiz partition'da event-time timer | CI.QUIET 2. dakikadan sonra veri göndermez. Son parçaları ve son sağlık dakikası yalnızca heartbeat'lerin ilerlettiği watermark ile tetiklenen timer sayesinde çıktı: 2 satır, 120 parça (eksiksiz). |
| Aynı job live ve bounded, aynı çıktı | `spike-live-1` (processingTime 5 s, Avro) ve `spike-bnd-3` (availableNow, Parquet): triggers 4 = 4, station_health 8 = 8, kopya 0, fark 0 (duvar saati alanları hariç). |
| Hive Avro okur | `MSCK REPAIR TABLE` sonrası `SELECT ... FROM triggers_avro` 4 satır döndürdü; `triggers_pq` de okunuyor. |

## Spike'ta çıkan sorunlar (raporun "en zor veri problemleri" bölümüne)

1. **Optimizer heartbeat'leri watermark'tan önce atıyordu.** `withWatermark(...).filter(type IS NULL)` yazınca
   Spark filtreyi watermark düğümünün altına itiyor (predicate pushdown). Heartbeat'ler watermark'a hiç
   ulaşmıyor, watermark son veri parçasında takılıyor, sessiz istasyonların timer'ları çalışmıyordu
   (checkpoint'te `batchWatermarkMs` = son parça − 30 s). Çözüm: koşulu event-time kolonuna bağlamak
   (`CASE WHEN type IS NULL THEN event_ts END IS NOT NULL`). Böylece optimizer filtreyi taşıyamıyor ve
   watermark = son heartbeat − 30 s oldu.
2. **Timer batch başına tek adım ilerliyordu.** Timer içinde yeni kurulan timer aynı batch'te tetiklenmez.
   Timer yalnızca kendi zamanına kadar serbest bırakınca bounded koşu sonunda tampon boşalmıyordu.
   Çözüm: timer tetiklendiğinde mevcut watermark'a kadar serbest bırakmak.
3. **Avro sıkıştırması.** Spark varsayılanı snappy, kurs scorer'ı (fastavro) snappy için `cramjam` ister.
   Avro codec `deflate` yapıldı (fastavro'da yerleşik).
4. **Ortam.** S3 (us-west-2) Türkiye'den bağlantı başına ~15 KB/s. Paralel byte-aralığı indirici
   (`scripts/fetch_waveforms.py`) ~665 KB/s sağladı (Dev günü 98 MB, 2,6 dk). macOS python.org Python'da
   SSL için `SSL_CERT_FILE=$(python -m certifi)`. Spark keyed state API'si `protobuf` paketini ister
   (imaja eklendi).

## Tasarım kararları
- İş mantığı `pulse/` içinde saf Python. Spark yalnızca state'i yükleyip `Channel`'ı çağırır. Fixture testleri
  state'i her olayda JSON'a yazıp geri okuyarak da çalışır, yani Spark'taki davranış testle aynıdır.
- **Idempotent dosya çıktısı:** foreachBatch her batch'in dosyalarını `<run_id>-b<batch_id>-` önekiyle
  yazar ve önce aynı önekli eski dosyaları siler. Yeniden başlatmada tekrar çalışan batch kopya üretmez.
  Kafka (`seis.triggers`) çıktısı en az bir kez gider, tüketici `trigger_id` ile tekilleştirir.
- Batch içinde satırlar Kafka (partition, offset) sırasıyla işlenir: deterministik.
- Watermark gecikmesi 30 s. Bu yalnızca *sessiz* istasyonların tamponunu etkiler. Aktif istasyonlar kendi
  parçalarıyla ilerler (referans kural), bu yüzden gecikme tetik gecikmesini artırmaz.

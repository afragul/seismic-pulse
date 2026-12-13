# AGENTS.md — Seismic Pulse (Track A, PySpark)

Bu dosya repoda çalışan kodlama ajanları (Claude Code, Codex, Cursor …) ve yeni gelen ekip üyeleri içindir.
Kurulum ve komutların uzun hali: [EKIP.md](EKIP.md). Açık işler: [YAPILACAKLAR.md](YAPILACAKLAR.md).
Ödev metni: `Seismic_Pulse_Term_Project.pdf` (v4). Teslim ve sunum: **30 Aralık 2026**.

Ekip Türkçe konuşur: açıklamalar, commit mesajları ve dokümanlar Türkçe olabilir. Kod, değişken adları ve tablo/kolon adları İngilizce.

## Proje bir cümlede
2019 Ridgecrest dalga formları ve deprem kataloğu Kafka'dan okunur; aynı PySpark Structured Streaming kodu hem canlı
(live → Avro) hem sınırlı (bounded, `Trigger.AvailableNow` → Parquet) koşar (Kappa). UC1 istasyon tetikleri,
UC2 aday deprem + katalog eşleştirme, UC3 bölge başına 7 günlük M≥3 olasılığı, UC4 ilk 3 saniyeden büyüklük tahmini.

## Değiştirilmeyecek dosyalar (kurs paketi)
Kökteki kurs paketi olduğu gibi kalır ve `SHA256SUMS` ile doğrulanır:
`README.md`, `SHA256SUMS`, `build/`, `contract/`, `data/`, `docker/docker-compose.yml`, `docker/conf/`, `fixtures/`,
`producers/`, `scorer/`, `seismohelpers/`, `test_vectors/`.
Bir şeyi değiştirmek gerekiyorsa sarmalayıcıyı bizim klasörlerimize yaz. Kontrol:
```bash
shasum -a 256 -c SHA256SUMS | grep -v ': OK$'   # boş çıkmalı
```
`data/` git'te yok (herkeste kurs klasöründen kopyası var). Büyük dosyaları (miniSEED, export, checkpoint) commit etme; `.gitignore` bunları dışarıda tutar.

## Kod düzeni
| Yer | Rol |
|---|---|
| `pulse/` | İş mantığı, **saf Python, Spark'sız**. `uc1.Channel`, `uc2.Network`, `dsp_fast`, `ml`, `config` |
| `jobs/` | Spark job'ları: `transformWithStateInPandas` içinde `pulse/` sınıflarını çağırır, tablolara yazar |
| `jobs/common.py` | SparkSession, Kafka okuma, `TableWriter` (idempotent dosya yazımı), checkpoint yolları |
| `jobs/provenance.py` | Her koşu `experiment_runs` tablosuna bir satır yazar |
| `config/rules/vN.json` | Tüm eşikler. Koda sayı gömme; `pulse.config.load_rules()` ile oku |
| `models/<ad>/<sürüm>.json` | Modeller JSON. Skorlama tek fonksiyon: `pulse.ml.score` |
| `hive/extra_tables.hql`, `scripts/hive.sh` | Ek Hive tabloları; init / repair / sql |
| `scripts/submit.sh` | Spark konteynerinde `spark-submit` |
| `tests/` | Kabul testleri; kurs fixture'ları ve test vektörleri |

**Ana kural:** yeni mantık önce `pulse/` içinde yazılır ve `tests/` ile test edilir, sonra `jobs/` içinden Spark'a bağlanır.
Canlı, bounded ve eğitim koşuları aynı fonksiyonları kullanmalı; ayrı bir `spark.read` pipeline'ı ile stateful mantık
yazmak ödevde açıkça yasak.

## Uyulması gereken değişmezler
- **Determinizm:** çıktı Kafka'nın (partition, offset) sırasına ve olay zamanına bağlı olmalı, sistem saatine ya da
  micro-batch sınırlarına değil. `tests/test_uc2.py` içindeki batching invariance testi bunu kontrol eder.
  Live ve bounded koşuların mantıksal çıktısı birebir aynı olmalı (`scripts/reconcile.py`).
- **Kimlikler deterministik:** `trigger_id = sha1(seed|kind|t|rule_version)`, `candidate_id = sha1(first_ms|first_seed)`.
  Rastgele UUID kullanma.
- **Zaman:** her şey UTC ve epoch ms. `*_event_ms` (2019 zaman çizgisi) ile `*_wall_ms` (sistem saati) asla
  birbirinden çıkarılmaz; tek istisna ödevdeki `replay_offset_ms` formülü.
- **State küçük kalır:** ham örnek tamponu tutulmaz (recursive STA/LTA + filtre durumu); state JSON'a serileşir.
- **Watermark:** heartbeat filtresi `withWatermark`'ın altına itilmesin diye `CASE WHEN ... END IS NOT NULL` kalıbı
  kullanılıyor (`jobs/uc1_job.py`). Bunu "sadeleştirme". Ayrıntı: [docs/spike.md](docs/spike.md).
- **Yazım idempotent:** `TableWriter` dosyaları `<run_id>-b<batch>-` önekiyle yazar ve aynı batch tekrar gelirse
  eskisini siler. Tablolara başka yoldan yazma.
- **Çıktı kontratı:** scorer'ın okuduğu altı tablonun adı ve kolonları değişmez
  (`triggers_avro`, `candidates_avro`, `station_health_avro`, `predictions_avro`, `region_profiles_pq`,
  `experiment_runs`). Avro şemaları `contract/avro/`. Yeni kolon eklenebilir, var olan silinemez.
- **Avro sıkıştırma:** `deflate` (snappy fastavro'da ek paket istiyor).
- **Provenance:** her koşu `record_run` ile sarılır, raporlanan her sayının bir `run_id`'si olur.
- **ML:** zamana göre böl (2010–2017 eğitim, 2018 doğrulama, 2019 canlı), asla rastgele böl.
  UC3 etiketleri `t + 14 gün`den önce `PENDING_LABEL`'dır, asla 0 sayılmaz. Track A'da eğitim Spark MLlib ile yapılır.

## Komutlar
```bash
. .venv/bin/activate
python -m pytest -q tests                       # hızlı, Docker gerektirmez — her değişiklikten sonra çalıştır
python -m pytest -q seismohelpers/python/tests
docker compose up -d --build                    # Kafka, HDFS, Hive, Spark
scripts/submit.sh jobs/uc1_job.py --mode bounded --run-id <id>
scripts/hive.sh repair && scripts/hive.sh sql "SELECT ..."
```
Geliştirme **Dev tier**'da yapılır: istasyonlar CLC, TOW2, SRT, JRC2, SLA; gün 2019-07-06. Tam veri (40 istasyon × 14 gün)
yaklaşık 20 GB disk istiyor; diski az olan makinede indirme başlatma.

## Ajanlar için çalışma kuralları
- `git push`, branch silme, `--force` ve `main`'e doğrudan commit yapma; kullanıcı açıkça istemedikçe commit atma.
  İş branch'te yapılır ve Pull Request ile birleşir.
- Bu makinede başka projelerin Docker konteynerleri ve imajları olabilir. Sadece bu reponun compose servislerini
  başlat/durdur; `docker system prune`, başka imaj veya volume silme gibi işlemleri sormadan yapma.
- HDFS'teki eski koşuları (`/seismic/...`, `/checkpoints/...`) silmeden önce sor; raporda kullanılıyor olabilirler.
- Eşik veya model değiştiren her iş yeni bir `rule_version` / `model_version` ile yapılır, eskisinin üzerine yazılmaz.
- Bir sonucu bitti diye raporlamadan önce testleri ve (varsa) kurs scorer'ını çalıştır; sayıları `run_id` ile ver.
- Bir işi bitirince [YAPILACAKLAR.md](YAPILACAKLAR.md) ve [EKIP.md](EKIP.md)'deki durum tablosunu güncelle.

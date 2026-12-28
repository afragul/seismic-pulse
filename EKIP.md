# Seismic Pulse — Track A (PySpark)

HPDP dönem projesi: Ridgecrest 2019 deprem dizisi üzerinde Kappa mimarili deprem tespiti,
7 günlük tahmin ve erken büyüklük kestirimi. Teslim ve sunum: **30 Aralık 2026**.

Ödev metni: `Seismic_Pulse_Term_Project.pdf` (v4). Kurs paketinin dosyaları (README.md, producers/, scorer/,
seismohelpers/, fixtures/, docker/docker-compose.yml …) **olduğu gibi kalır, değiştirmiyoruz**: checksum ile doğrulanır.

Açık işler ve kim ne yapıyor: [YAPILACAKLAR.md](YAPILACAKLAR.md). Kodlama ajanları (Claude Code, Codex …) için kurallar: [AGENTS.md](AGENTS.md).

## Klasörler

| Klasör | Ne var |
|---|---|
| `data/`, `producers/`, `scorer/`, `seismohelpers/`, `fixtures/`, … | Kurs paketi (course-assets-v1), olduğu gibi. `data/` git'te yok |
| `pulse/` | Bizim çekirdek kodumuz: saf Python, Spark'tan bağımsız (UC1–UC4 mantığı) |
| `jobs/` | Spark job'ları: `pulse/` fonksiyonlarını keyed state içinde çağırır (live ve bounded aynı kod) |
| `scripts/` | `submit.sh` (Spark job başlat), `hive.sh` (DDL, MSCK, sorgu), `fetch_waveforms.py` (paralel S3 indirme), `spike_produce.py` |
| `hive/`, `docs/` | Ek Hive tabloları; spike ve rapor notları |
| `config/rules/` | Eşikler ve kurallar, `rule_version` ile (`v1.json`, ileride `v2.json`) |
| `tests/` | Kabul testleri (fixture'lar) |
| `docker-compose.yml`, `docker/spark/` | Bizim: kurs kümesini (`docker/docker-compose.yml`) alır, Spark ekler |

**Ana kural:** iş mantığı `pulse/` içinde yazılır ve test edilir. `jobs/` sadece Spark'a bağlar.
Böylece canlı koşu, bounded koşu ve UC4 eğitim koşusu aynı fonksiyonları kullanır (Kappa).

## Kurulum

Gerekenler: Docker Desktop (en az 8 GB RAM ayır), Python 3.11+.

**1. Repo ve veri.** Repoyu klonla, sonra kendi `course-assets-v1` klasöründeki `data/` klasörünü
(~200 MB, git'te yok) repo köküne kopyala. Doğrula:
```bash
shasum -a 256 -c SHA256SUMS | grep -v ': OK$'    # hiçbir satır çıkmamalı
```

**2. Python ve küme.**
```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m pytest -q tests                            # bizim testler
python -m pytest -q seismohelpers/python/tests
python scorer/test_scorer.py

docker compose up -d --build                         # Kafka :9092, HDFS UI :9870, Hive :10000, Spark UI :4040
docker compose exec spark bash                       # Spark konteynerine gir
```
**Dikkat:** namenode konteyneri her başlatıldığında HDFS'i yeniden formatlar (kurs compose'undaki `ENSURE_NAMENODE_DIR` gerçek dizini göstermiyor).
Docker'ı durdurmadan, yeniden başlatmadan önce sonuçları 5. adımdaki gibi HDFS'ten yerel klasöre kopyala.

**3. Dev verisini indir ve akıt.** S3 bağlantı başına çok yavaş (~15 KB/s), bu yüzden paralel indirici kullan:
```bash
export SSL_CERT_FILE=$(python -m certifi)            # macOS python.org Python için SSL
python scripts/fetch_waveforms.py --stations dev --days 2019-07-06     # 98 MB, ~3 dk
python producers/waveform_producer.py --stations dev \
  --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z --speed max
# Katalog (UC2 eşleştirmesi ve UC3 için): yeni kurulan kümede yalnızca BİR kez (ikinci kez yüklersen mesajlar çiftlenir)
python producers/catalog_producer.py --start 2019-06-04T00:00:00Z --end 2020-01-15T00:00:00Z --speed max
```

**4. Hive tabloları (bir kez) ve job'lar.**
```bash
scripts/hive.sh init                                  # kontrat + ek tablolar
scripts/submit.sh jobs/uc1_job.py --mode live    --run-id dev-live-001 --stop-when-idle 2
scripts/submit.sh jobs/uc1_job.py --mode bounded --run-id dev-bnd-001
scripts/hive.sh repair && scripts/hive.sh sql "SELECT count(*) FROM triggers_avro WHERE run_id='dev-live-001'"
```

**Deney 3 (v2) için.** `alert_tier` alanını tablolara bir kez ekle. v2 eğitildi (`train-uc4-v2b`), dosyası repoda; v1'in yanında koş:
```bash
scripts/hive.sh evolve
scripts/submit.sh jobs/uc1_job.py --mode live --run-id exp3b-v2-uc1 --rule-version v2 --stop-when-idle 2
scripts/submit.sh jobs/uc2_job.py --mode live --run-id exp3b-v2-uc2 --rule-version v2 --model eew_magnitude:v2 --stop-when-idle 2
```

**UC4 / Deney 5: gerçek hızda 60 dakikalık pencereler.** Her deprem iki koşu (L=5s ve L=1s), toplam ~2 saat 20 dk.
Gecikme makineye bağlı: bir depremin iki koşusu **aynı makinede**, sırayla koşulur (paralel değil). M6.4 için:
```bash
git pull                                              # eew5-* senaryoları main'de olmalı
export SSL_CERT_FILE=$(python -m certifi)
python scripts/fetch_waveforms.py --stations dev --days 2019-07-04     # ~60 MB; koşudan ÖNCE indir
docker compose up -d --build && scripts/hive.sh init  # küme zaten açıksa yeniden başlatma
python producers/catalog_producer.py --start 2019-06-04T00:00:00Z --end 2020-01-15T00:00:00Z --speed max  # yalnız yeni kümede, bir kez (3. adım)
mkdir -p export && caffeinate -i python scripts/uc4_eew_live.py --only eew5-m64 --export export/eew5 2>&1 | tee export/eew5-m64.log
```
M7.1 için `--days 2019-07-06` ve `--only eew5-m71`. Koşu boyunca bilgisayar açık ve şarjda kalsın, ağır iş yapılmasın (`caffeinate` yalnız macOS'ta var; Windows/Linux'ta onu sil ve uykuyu kapat).
Bitince `export/eew5` klasörünü, `export/eew5-m64.log` dosyasını ve makine bilgisini (macOS `sysctl -n machdep.cpu.brand_string`, WSL/Linux `lscpu | grep "Model name"`,
Docker Desktop'ta ayrılan CPU/RAM) zip'leyip gönder.

**5. Puanlama (kurs scorer'ı).**
```bash
docker compose exec -T namenode bash -c "rm -rf /tmp/exp && hdfs dfs -get /seismic /tmp/exp"
rm -rf export/son && mkdir -p export/son && docker compose cp namenode:/tmp/exp/. export/son   # export/ klasörünün tamamını silme: yedekler orada
python scorer/scorer.py --export export/son --run-id dev-live-001 --uc 1 --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z
```

Teknoloji spike'ının sonuçları ve karşılaşılan sorunlar: [docs/spike.md](docs/spike.md).

## Durum

| Parça | Durum |
|---|---|
| Kurulum, kurs paketi, testler | ✅ 114 test (`tests` 108 + `seismohelpers` 6) |
| UC1 çekirdeği (`pulse/uc1.py`), 5 fixture × L=1s/5s | ✅ 20/20 test |
| Teknoloji spike (keyed state, timer, live = bounded, Avro → Hive) | ✅ [docs/spike.md](docs/spike.md) |
| UC1 Spark job'u (`jobs/uc1_job.py`), live + bounded, idempotent yazım | ✅ Dev günü üzerinde puanlanıyor |
| UC2 association + katalog eşleştirme (`pulse/uc2.py`, `jobs/uc2_job.py`) | ✅ Tam veri: resmi eşleştirmeyle uyum %99,17 (`full-uc2-live-001`) |
| UC3 bölge profilleri + tahmin | ✅ `forecast_m3_7d` v1 |
| UC4 erken büyüklük: Pd/τc UC1'de, tahmin UC2'de | ✅ `eew_magnitude` v1 (`train-uc4-v1`); tam veride MAE 0,850 (`full-uc2-live-001`) |
| ML platformu (JSON model, tek skorlama fonksiyonu: `pulse/ml.py`) | ✅ Ortak tablolar ve gecikmeli etiket (`jobs/eval_ml.py`) |
| Tam veri (40 istasyon × 14 gün) | ✅ `full-live-001`, `full-bnd-001`, `full-uc2-live-001`, `full-uc2-bnd-001` |
| Deneyler (reconciliation, jitter, v2, kill/restart, performans) | 🟡 Deney 3 (v2) ve Deney 1'in aday/tahmin karşılaştırması Dev'de tamam, tam veride koşulmadı; bkz. [YAPILACAKLAR.md](YAPILACAKLAR.md) |
| Rapor + demo | 🟡 canlı demo hazır (`python scripts/demo.py`); deney özeti: `docs/seismic_pulse_rapor.pdf`; ödevin istediği bölümler eksik |

## Çalışma kuralları
- Her zaman UTC. `_event_ms` (2019 zaman çizgisi) ile `_wall_ms` (sistem saati) asla birbirinden çıkarılmaz.
- Eşik değerleri koda gömülmez, `config/rules/` dosyalarından okunur.
- Geliştirme Dev tier'da (CLC, TOW2, SRT, JRC2, SLA; 2019-07-06) yapılır, tam veri en sonda.
- Her koşu `experiment_runs` tablosuna bir satır yazar. Rapordaki her sayının bir `run_id`'si olur.
- `main`'e doğrudan push yerine branch + pull request kullanılır, testler geçmeden merge edilmez.

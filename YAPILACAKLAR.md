# Yapılacaklar

Teslim ve sunum: **30 Aralık 2026**. Puanlar ödevin 8.3 bölümünden (toplam 100).
Bir işi alan kişi **Sahip** sütununa adını yazsın, işi kendi branch'inde yapsın (örneğin `git checkout -b uc3`) ve
Pull Request açsın. Bitince satırı ✅ yapın, sonuçları `run_id` ile **Not** sütununa yazın.

Durum: ✅ bitti · 🟡 kısmen · ⏳ başlanmadı · ⛔ engelli

## Engeller
| İş | Durum | Not |
|---|---|---|
| Tam veri için disk | ✅ | 40 istasyon × 14 gün canlı + bounded koşuları tamamlandı (`full-*-live-001`, `full-*-bnd-001`) |

## UC1 — İstasyon tetikleri (15)
| İş | Sahip | Durum | Not |
|---|---|---|---|
| Sıralama tamponu, duplicate, geç chunk, gap reset, health (`pulse/uc1.py`) | | ✅ | 5 fixture × L=1s/5s geçiyor |
| Spark job, live + bounded (`jobs/uc1_job.py`) | | ✅ | `dev-live-001` = `dev-bnd-001` |
| Dev günü scorer: precision / recall / latency | | ✅ | P 0,40 · R 0,38 · medyan 100 ms (`dev-live-001`) |
| station_health eksiksizliği | | ✅ | `dev-live-004`: 7.195 / 7.200; eksik 5 satır her istasyonun 23:59 dakikası (akış bitince dakikayı kapatacak veri gelmiyor), diğer dakikalar tam. Rapor metni: `rapora_eklenecekler.md` #10 |
| Tam veri (14 gün) scorer sonuçları | | ✅ | P %24,39 · R %47,36 · medyan 120 ms (`full-live-001`) |
| İsteğe bağlı: v1'i iyileştirme denemesi, ikisini de raporla | | ⏳ | M7.1 günü yoğunluk nedeniyle recall düşük |

## UC2 — Adaylar ve katalog eşleştirme (15)
| İş | Sahip | Durum | Not |
|---|---|---|---|
| Association + yaşam döngüsü + greedy eşleştirme (`pulse/uc2.py`) | | ✅ | testlerde resmi eşleştirmeyle aynı |
| Spark job (`jobs/uc2_job.py`) | | ✅ | Dev: eşleşme %90,2, uyum %99,4 (`dev-uc2-live-003` = `dev-uc2-bnd-003`) |
| Kabul örnekleri: bir REVISED, bir UNMATCHED → MATCHED, yoğun bir saat replay sonrası birebir aynı | | ✅ | 645 REVISED, 6 UNMATCHED→MATCHED, M7.1 saati 29/29 1-1 ve 0 fark (`scripts/uc2_accept.py` + Hive) |
| Tam veri metrikleri (eşleşme oranı, günlük yanlış aday, DISCARDED payı, time-to-match) | | ✅ | Discarded %21,60 · M≥2,5 R %80,58 · uyum %99,17 (`full-uc2-live-001`) |

## UC3 — Bölge profilleri ve 7 günlük tahmin (15) — diske ihtiyaç yok, sadece katalog
| İş | Sahip | Durum | Not |
|---|---|---|---|
| Hücre başına `event_id → son sürüm` haritası (revizyon hücre değiştirebilir) | | ✅ | `pulse/uc3.py`, 140 hücre |
| Slot tick'lerinde (00/06/12/18 UTC) tüm hücreler için özellikler, `available_at ≤ t` | | ✅ | `jobs/uc3_job.py` (`uc3-live-002` = `uc3-bnd-002`) |
| `region_profiles_pq` tablosu (kontrat) | | ✅ | 24.640 satır (`uc3-bnd-002`) |
| `forecast_m3_7d` lojistik regresyon (Spark MLlib) + base rate `1 − exp(−7λ)` | | ✅ | `jobs/train_uc3.py` → `models/forecast_m3_7d/v1.json` (`train-uc3-v1`). **Sınırlama:** uzun dönem oranları 2000–2017'nin tamamından, eğitim satırları sonraki eğitim yıllarını görüyor (2018/2019 değerlendirmesi etkilenmiyor). Rapor metni #11, #14; düzeltme v2 için: genişleyen ortalama |
| Etiketler: `t + 14 gün`de karar, öncesi `PENDING_LABEL` | | ✅ | `pulse/uc3.py::delayed_label`, `tests/test_uc3.py` |
| Warm-up: 2019-07-04 öncesi slotlar `is_warmup` | | ✅ | `uc3-live-002` / `uc3-bnd-002` |
| Kabul: 3 hücrenin n_30d'si bağımsız Hive sorgusuyla aynı | | ✅ | 5/5 hücre `exact_match=true` (`uc3-bnd-002`) |
| Kabul: revizyon fixture'ları (M2.9 → M3.1, hücre değiştiren olay) | | ✅ | `tests/test_uc3.py` (63 passed) |
| Kabul: 2018 ve 2019 Brier + Brier skill, 2019 için 10 kutulu kalibrasyon grafiği | | ✅ | 2018 BSS 0,2947 · 2019 BSS 0,3230 (`uc3-eval-live-003`), `docs/uc3_calibration_2019.png` |
| Kabul: Ridgecrest hücresi 4–17 Temmuz grafiği, M6.4 ve M7.1 işaretli + yorum paragrafı | | ✅ | `docs/uc3_ridgecrest_2019_07.png` (`uc3-live-002`) |

## UC4 — Erken büyüklük ve alarm gecikmesi (10)
| İş | Sahip | Durum | Not |
|---|---|---|---|
| Pd / τc (UC1) + özellikler ve tahmin (UC2), zaman alanları | | ✅ | v0 literatür modeli |
| Eğitim satırları: `training_windows` olaylarını aynı UC1+UC2 koduyla bounded koş | | ✅ | `seis.training.chunks` (545.650 mesaj) → `uc4-train-uc1` + `uc4-train-uc2` bounded Spark koşuları tamamlandı |
| Hariç kalan olayları büyüklük ve istasyona göre raporla (pick ±1 s) | | ✅ | Resmi Spark raporu (`v1.json`): 492 olaydan 306 kullanıldı, 186 elendi (`174 pick_mismatch`, `11 no_candidate`, `1 no_window`); en çok `CI.ISA..HHZ` (27), `CI.WOR..HHZ` (25), `CI.CCC..HHZ` (17) |
| v1 modeli Spark MLlib ile: 2010–2017 eğitim, 2018 doğrulama | | ✅ | `train-uc4-v1` → `models/eew_magnitude/v1.json` + HDFS + 4 ortak ML tablosu; train (n=291) MAE 0,1783 (taban 0,3135), val (n=15) MAE 0,1856 (taban 0,3033) |
| MAE 2018 ve 2019 canlı; M≥4 için hit / miss / false alarm | | ✅ | 2018 val MAE 0,1856; 2019-07-06 Dev canlı (`dev-uc4-v1-live-001`, n=1021) MAE 0,3880; M≥4: 12 hit / 60 miss / 10 false alarm (DISCARDED adaya alarm = false) |
| Gecikmeler: scoring ve end-to-end, medyan + p95 | | ✅ | `--speed 1` (`scripts/uc4_eew_live.py`), **28 Ara yeniden ölçüldü:** M6.4 L=5s scoring 9929 / e2e 32468 ms, L=1s 8039 / 22448 ms; M7.1 L=5s 11833 / 37030 ms, L=1s 9981 / 28987 ms (`eew4-m64-l5`, `eew4-m64-l1`, `eew4-m71-l5`, `eew4-m71-l1`; tek büyük olayda med=p95). Eski `eew-*` sayıları kullanılmamalı: geliş saati geç kaydediliyordu ve deprem Spark açılırken oynatılıyordu. **28 Ara, 60 dk pencereler (`eew5-*`, rapor için esas):** e2e medyan/p95 M6.4 L=5s 22,6/26,0 s, L=1s 17,9/22,1 s (26 tahmin, Windows/WSL2 makinesi); M7.1 L=5s 31,7/38,8 s, L=1s 26,2/29,8 s (40 tahmin, Mac). Ayrıntı: `export/rapor/deney5_m71_sude.md` |
| `--speed 1` pencerelerinde M6.4 ve M7.1 için şehir başına lead time, blind zone şehirleri | | ✅ | S=3,5 km/s, `eew4-*`. Blind zone L=1s: Ridgecrest, Trona, Barstow; L=5s: ayrıca Bakersfield, Lancaster. LA: M6.4 14,55→24,57 s, M7.1 13,16→21,20 s (L=5s→1s); Las Vegas: 21,19→31,21 s, 20,55→28,59 s. **`eew5-*` (60 dk):** blind zone L=1s her iki depremde Ridgecrest, Trona; L=5s ayrıca Barstow (M7.1'de Lancaster da). LA L=5s→1s: M6.4 22,5→29,6 s, M7.1 18,6→27,0 s |
| Gecikme bütçesi L=1s ve 5s için; büyük depremlerde düşük tahmin var mı | | ✅ | L=5s→1s (`eew4-*`) M6.4'te 10,0 s (41,5→31,5 s), M7.1'de 8,0 s (44,0→36,0 s) kazanç; fark L'den büyük çünkü micro-batch 8-13 s sürüyor. Büyük depremlerde düşük tahmin belirgin: 2019-07-06 M≥4 ort. hata -0,441 (n=22), M6.4→M5,09 (-1,31), M7.1→M5,00 (-2,10). **`eew5-*`:** uyarı M6.4 33,6→26,4 s, M7.1 38,5→30,2 s; aynı depremin iki koşusunda tahminler birebir aynı (26 ve 40), yalnız zaman değişiyor. UC2'nin `experiment_runs` satırı L'yi 5000 gösteriyordu (UC2 L'yi kullanmaz); artık `--lateness-ms` ile UC1'le aynı değer kaydediliyor |

## ML platformu (Kappa puanının parçası)
| İş | Sahip | Durum | Not |
|---|---|---|---|
| JSON model formatı + tek skorlama fonksiyonu (`pulse/ml.py`) | | ✅ | |
| Ortak tablolar `model_name` kolonlu: training set, registry, predictions, labels, evaluation | | ✅ | 5 ortak Parquet tablosunda (`ml_training_sets_pq`, `model_registry_pq`, `predictions_pq`, `ml_labels_pq`, `ml_evaluation_pq`) `forecast_m3_7d` ve `eew_magnitude` birlikte dolu ve Hive'da doğrulandı |
| Gecikmeli etiket join'i: etiket gelince ve değişince yeniden değerlendir | | ✅ | `jobs/eval_ml.py` (`--as-of`) + `tests/test_eval_ml.py`: UC3 `2019-07-25→2020-02-01` (4.060→109.200 olgun, +105.140 yeni, Brier 0,0146→0,0168); UC4 `2019-07-06T12→2019-07-20` (331→651 olgun, +320 yeni, 263 revize, MAE 0,4096→0,3880) |
| Eğitim ve canlıda aynı özellik fonksiyonları, point-in-time training set | | ✅ | UC3 + UC4 aynı `pulse/` fonksiyonları |

## Deneyler (Kappa 15 · Robustness 20)
| # | İş | Sahip | Durum | Not |
|---|---|---|---|---|
| 1 | Reconciliation: 14 gün live vs bounded, her farkı sınıflandır | | ✅ | **28 Ara, tam veri (Ülkü):** `full-live-001`/`full-bnd-001` 841.176 tetik AYNI; `full-uc2-live-001`/`full-uc2-bnd-001` 194.700 aday geçişi ve 50.416 tahmin AYNI; `station_health` 8.877.659 satır, iki koşuda aynı 8.074.436 tekrar, yalnız-birinde 0. **UC3:** `exp4b-ref-uc3` (live) / `exp1-uc3-bnd` (bounded) 126.000 profil ve 126.000 tahmin AYNI (`export/rapor/exp1-uc3.txt`). Önceki not: `triggers`, `candidates`, `predictions` 0/0 fark; `station_health` kopya sebebi sınıflandırıldı. `scripts/reconcile.py` artık `candidates`, `predictions` ve `region_profiles` tablolarını da karşılaştırıyor; `full-*` ve `uc3-*` çiftlerinde çalıştırılıp çıktısı rapora konacak **28 Ara, Dev:** `exp3b-v1-uc2` (live) ile `exp1b-v1-uc2-bnd` (bounded): 3796 aday geçişi ve 980 tahmin birebir AYNI; tam veride (`full-uc2-live-001` / `full-uc2-bnd-001`) ve `region_profiles` için henüz koşulmadı |
| 2 | Late-data: bir gün `--jitter 0/5` × L=1s/5s, tetik / aday / geç chunk sayıları | | ✅ | `exp2-j{0,5}-l{1,5}-uc{1,2}`, her biri live (28 Ara) ve bounded (23 Ara), Ülkü. j0-l1, j0-l5, j5-l5: iki modda 11.454 tetik, 980 aday (3.796 geçiş), 0 geç chunk. j5-l1: tetik 259 / 282, aday 0, geç chunk 57.122 / 57.226 (live / bounded). Sınıflandırılmış fark: yalnız jitter + kısa L'de %0,2; olası neden UC1 tamponunun Spark watermark'ıyla (micro-batch sınırlarında) bırakılması, ayrıca test edilmedi (`export/rapor/exp2_tam_ulku.txt`, `exp2_bounded_ulku.txt`) |
| 3 | v2: tetik eşiği 4,0 → 3,5 (`config/rules/v2.json`), bir modelin v2'si + yeni varsayılanlı alan; Hive'da karşılaştırma, switch / rollback, Avro şema çözümleme | | ✅ | **Dev tier (5 istasyon, 2019-07-06; tam veride koşulmadı).** Gerçek v2: `train-uc4-v2b` (306 olay, reg 0,1; doğrulama MAE 0,211, v1 0,186). v1 `exp3b-v1-uc2`: 980 tahmin, ort. 2,8298, 21 alarm, MAE 0,388. v2 `exp3b-v2-uc1` + `exp3b-v2-uc2`: 1099 tahmin, ort. 2,8568, 12 alarm, MAE 0,479. v1 modeline dönüş `exp3b-rollback-uc2` (kural v2): 1099 tahmin, 25 alarm, MAE 0,399. v2 modeli daha iyi değil; deney sürüm geçişini gösterir. Hive: eski Avro dosyası (`dev-uc2-live-001`, 980 kayıt) `alert_tier='STANDARD'` okunuyor. Dev gününde en yüksek v2 tahmini 4,558 olduğu için `HIGH` (≥ 5,0) hiç oluşmadı. Eski `exp3-v2-m2-uc2` sayıları (ort. 3,0500, 209 alarm) eğitilmemiş bir model dosyasından geldiği için raporda kullanılmamalı |
| 4 | Fault tolerance: M7.1 saatinde job'u öldür, yeniden başlat; kayıp / tekrar yok, recovery süresi | | ✅ | `exp4-ft-crash` `SIGKILL` + checkpoint recovery: 0 kayıp / 0 kopya (13.574 trigger, 14.400 health). **28 Ara, Dev:** `exp4b-ft-uc1` ve `exp4b-ft-uc2` SIGKILL sonrası ilk batch'e kadar yaklaşık 64 s ve 62 s; `dev-live-004` ve `exp4b-ref-uc2` ile birebir AYNI (11.454 tetik, 7.195 health, 3.796 aday geçişi, 980 tahmin). UC3: `exp4b-ft-uc3` yaklaşık 100 s, `exp4b-ref-uc3` ile birebir AYNI (126.000 profil, 126.000 tahmin) |
| 5 | Performans: 14 gün `--speed max`, paralellik 1/2/4; `--speed 1` gecikmeleri; Avro vs Parquet boyut ve sorgu süresi | | 🟡 | PAR 1→4 2,66× batch hızlanma (1,07 milyon parça; 14 günün tamamıyla koşulmadı); 14 gün Avro 74,85 MB vs Parquet 124,36 MB; Hive süreleri ölçüldü. `--speed 1` gecikmeleri 60 dk pencerelerde ölçüldü (`eew5-*`, UC4 satırları) |
| 6 | Provenance: her koşu `experiment_runs` satırı | | ✅ | `jobs/provenance.py`. **28 Ara, Hive:** 39 satır, 28 run_id, her (run_id, run_kind) tekil; `source_offsets` yalnız Kafka okumayan `train-uc4-v2b`de boş (`export/rapor/experiment_runs_tekillik.txt`). Offset alınamazsa artık uyarı yazılıyor. `TableWriter` HDFS rename sonucunu kontrol ediyor, başarısızsa staging silinmeden hata veriyor (`tests/test_table_writer.py`) |

## Teslim (Rapor ve demo 10)
| İş | Sahip | Durum | Not |
|---|---|---|---|
| Rapor: isimler, öğrenci numaraları, track seçimi ve gerekçesi | | ⏳ | |
| Rapor: teknoloji spike | | 🟡 | taslak: `docs/spike.md` |
| Rapor: deployment diyagramı, her şeyin nasıl çalıştırılacağı | | ⏳ | |
| Rapor: her kabul kontrolü ve deney için bir bölüm (run_id + scorer çıktısı + Hive ekran görüntüsü) | | ⏳ | |
| Rapor: en zor veri problemleri, başka track neyi farklı yapardı | | ⏳ | watermark pushdown, S3 hızı, scorer belirsizliği |
| `.zip`: kod, config, Hive DDL, Avro şemaları, kural ve model JSON'ları | | ⏳ | |
| Sunum + canlı demo: kısa bir pencereyi replay et, tetik ve adayları göster, Hive'da sorgula | | 🟡 | demo hazır: `python scripts/demo.py` (~6,5 dk; `demo-28-1513`: M7.1 uyarısı +32 s, katalogla MATCHED). Yedek: `--replay-log` |

## Önerilen sıra
1. **Şimdi (disk gerekmez):** UC3, UC4 eğitimi, ML platform tabloları, deney 2 ve 3 (Dev tier).
2. **Disk çözülünce:** tam veri indirme ve live + bounded koşular, ardından deney 1, 4, 5.
3. **Son hafta:** rapor, ekran görüntüleri, demo provası.

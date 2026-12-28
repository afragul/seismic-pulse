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
| `forecast_m3_7d` lojistik regresyon (Spark MLlib) + base rate `1 − exp(−7λ)` | | ✅ | `jobs/train_uc3.py` → `models/forecast_m3_7d/v1.json` (`train-uc3-v1`) |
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
| Gecikmeler: scoring ve end-to-end, medyan + p95 | | ✅ | `--speed 1` (`scripts/uc4_eew_live.py`): M6.4 L=5s scoring 9030 / e2e 10813 ms, L=1s 5991 / 8738 ms; M7.1 L=5s 7047 / 10538 ms, L=1s 6061 / 9361 ms (tek büyük olayda med=p95) |
| `--speed 1` pencerelerinde M6.4 ve M7.1 için şehir başına lead time, blind zone şehirleri | | ✅ | S=3,5 km/s. M6.4 (`eew-m64-l5`/`l1`): BZ = Ridgecrest, Trona, Barstow (LA 22,26→25,16 s, Las Vegas 28,90→31,80 s). M7.1 (`eew-m71-l5-002`/`eew-m71-l1-003`): L=5s BZ = Ridgecrest, Trona, Barstow (-0,55 s); L=1s Barstow BZ dışı (+4,02 s), LA 24,92→29,48 s, Las Vegas 32,30→36,87 s |
| Gecikme bütçesi L=1s ve 5s için; büyük depremlerde düşük tahmin var mı | | ✅ | L=5s→1s M6.4'te 2,91 s (33,76→30,85 s), M7.1'de 4,57 s (32,23→27,66 s) kazanç. Büyük depremlerde düşük tahmin belirgin: 2019-07-06 M≥4 ort. hata -0,441 (n=22), M6.4→M5,09 (-1,31), M7.1→M5,00 (-2,10) |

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
| 1 | Reconciliation: 14 gün live vs bounded, her farkı sınıflandır | | 🟡 | `triggers`, `candidates`, `predictions` 0/0 fark; `station_health` kopya sebebi sınıflandırıldı. `scripts/reconcile.py` artık `candidates`, `predictions` ve `region_profiles` tablolarını da karşılaştırıyor; `full-*` ve `uc3-*` çiftlerinde çalıştırılıp çıktısı rapora konacak **28 Ara, Dev:** `exp3b-v1-uc2` (live) ile `exp1b-v1-uc2-bnd` (bounded): 3796 aday geçişi ve 980 tahmin birebir AYNI; tam veride (`full-uc2-live-001` / `full-uc2-bnd-001`) ve `region_profiles` için henüz koşulmadı |
| 2 | Late-data: bir gün `--jitter 0/5` × L=1s/5s, tetik / aday / geç chunk sayıları | | ✅ | `exp2-j{0,5}-l{1,5}-uc{1,2}` doğrulandı; `j5-l1` altında 57.226 geç chunk |
| 3 | v2: tetik eşiği 4,0 → 3,5 (`config/rules/v2.json`), bir modelin v2'si + yeni varsayılanlı alan; Hive'da karşılaştırma, switch / rollback, Avro şema çözümleme | | ✅ | **Dev tier (5 istasyon, 2019-07-06; tam veride koşulmadı).** Gerçek v2: `train-uc4-v2b` (306 olay, reg 0,1; doğrulama MAE 0,211, v1 0,186). v1 `exp3b-v1-uc2`: 980 tahmin, ort. 2,8298, 21 alarm, MAE 0,388. v2 `exp3b-v2-uc1` + `exp3b-v2-uc2`: 1099 tahmin, ort. 2,8568, 12 alarm, MAE 0,479. v1 modeline dönüş `exp3b-rollback-uc2` (kural v2): 1099 tahmin, 25 alarm, MAE 0,399. v2 modeli daha iyi değil; deney sürüm geçişini gösterir. Hive: eski Avro dosyası (`dev-uc2-live-001`, 980 kayıt) `alert_tier='STANDARD'` okunuyor. Dev gününde en yüksek v2 tahmini 4,558 olduğu için `HIGH` (≥ 5,0) hiç oluşmadı. Eski `exp3-v2-m2-uc2` sayıları (ort. 3,0500, 209 alarm) eğitilmemiş bir model dosyasından geldiği için raporda kullanılmamalı |
| 4 | Fault tolerance: M7.1 saatinde job'u öldür, yeniden başlat; kayıp / tekrar yok, recovery süresi | | ✅ | `exp4-ft-crash` `SIGKILL` + checkpoint recovery: 0 kayıp / 0 kopya (13.574 trigger, 14.400 health) |
| 5 | Performans: 14 gün `--speed max`, paralellik 1/2/4; `--speed 1` gecikmeleri; Avro vs Parquet boyut ve sorgu süresi | | ✅ | PAR 1→4 2,66× batch hızlanma; 14 gün Avro 74,85 MB vs Parquet 124,36 MB; Hive süreleri ölçüldü |
| 6 | Provenance: her koşu `experiment_runs` satırı | | ✅ | `jobs/provenance.py` |

## Teslim (Rapor ve demo 10)
| İş | Sahip | Durum | Not |
|---|---|---|---|
| Rapor: isimler, öğrenci numaraları, track seçimi ve gerekçesi | | ⏳ | |
| Rapor: teknoloji spike | | 🟡 | taslak: `docs/spike.md` |
| Rapor: deployment diyagramı, her şeyin nasıl çalıştırılacağı | | ⏳ | |
| Rapor: her kabul kontrolü ve deney için bir bölüm (run_id + scorer çıktısı + Hive ekran görüntüsü) | | ⏳ | |
| Rapor: en zor veri problemleri, başka track neyi farklı yapardı | | ⏳ | watermark pushdown, S3 hızı, scorer belirsizliği |
| `.zip`: kod, config, Hive DDL, Avro şemaları, kural ve model JSON'ları | | ⏳ | |
| Sunum + canlı demo: kısa bir pencereyi replay et, tetik ve adayları göster, Hive'da sorgula | | ⏳ | |

## Önerilen sıra
1. **Şimdi (disk gerekmez):** UC3, UC4 eğitimi, ML platform tabloları, deney 2 ve 3 (Dev tier).
2. **Disk çözülünce:** tam veri indirme ve live + bounded koşular, ardından deney 1, 4, 5.
3. **Son hafta:** rapor, ekran görüntüleri, demo provası.

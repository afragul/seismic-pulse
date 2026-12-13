# Yapılacaklar

Teslim ve sunum: **30 Aralık 2026**. Puanlar ödevin 8.3 bölümünden (toplam 100).
Bir işi alan kişi **Sahip** sütununa adını yazsın, işi kendi branch'inde yapsın (örneğin `git checkout -b uc3`) ve
Pull Request açsın. Bitince satırı ✅ yapın, sonuçları `run_id` ile **Not** sütununa yazın.

Durum: ✅ bitti · 🟡 kısmen · ⏳ başlanmadı · ⛔ engelli

## Engeller
| İş | Durum | Not |
|---|---|---|
| Tam veri için disk | ⛔ | 40 istasyon × 14 gün ≈ 11 GB miniSEED + Kafka 6–10 GB + HDFS. Ya diski geniş bir ekip üyesi koşar ya da yer açılır |

## UC1 — İstasyon tetikleri (15)
| İş | Sahip | Durum | Not |
|---|---|---|---|
| Sıralama tamponu, duplicate, geç chunk, gap reset, health (`pulse/uc1.py`) | | ✅ | 5 fixture × L=1s/5s geçiyor |
| Spark job, live + bounded (`jobs/uc1_job.py`) | | ✅ | `dev-live-001` = `dev-bnd-001` |
| Dev günü scorer: precision / recall / latency | | ✅ | P 0,40 · R 0,38 · medyan 100 ms (`dev-live-001`) |
| Tam veri (14 gün) scorer sonuçları | | ⛔ | disk |
| İsteğe bağlı: v1'i iyileştirme denemesi, ikisini de raporla | | ⏳ | M7.1 günü yoğunluk nedeniyle recall düşük |

## UC2 — Adaylar ve katalog eşleştirme (15)
| İş | Sahip | Durum | Not |
|---|---|---|---|
| Association + yaşam döngüsü + greedy eşleştirme (`pulse/uc2.py`) | | ✅ | testlerde resmi eşleştirmeyle aynı |
| Spark job (`jobs/uc2_job.py`) | | ✅ | Dev: eşleşme %90, uyum %95 (`dev-uc2-live-001`) |
| Kabul örnekleri: bir REVISED, bir UNMATCHED → MATCHED, yoğun bir saat replay sonrası birebir aynı | | ⏳ | Hive sorgusu + ekran görüntüsü |
| Tam veri metrikleri (eşleşme oranı, günlük yanlış aday, DISCARDED payı, time-to-match) | | ⛔ | disk |

## UC3 — Bölge profilleri ve 7 günlük tahmin (15) — diske ihtiyaç yok, sadece katalog
| İş | Sahip | Durum | Not |
|---|---|---|---|
| Hücre başına `event_id → son sürüm` haritası (revizyon hücre değiştirebilir) | | ⏳ | `data/regions.geojson`, 140 hücre |
| Slot tick'lerinde (00/06/12/18 UTC) tüm hücreler için özellikler, `available_at ≤ t` | | ⏳ | n_1d, n_7d, n_30d, n_m3_30d, max_mag_7d, hours_since_m3, rate_ratio_7d, fault_km |
| `region_profiles_pq` tablosu (kontrat) | | ⏳ | |
| `forecast_m3_7d` lojistik regresyon (Spark MLlib) + base rate `1 − exp(−7λ)` | | ⏳ | tahminler asla yeniden yazılmaz |
| Etiketler: `t + 14 gün`de karar, öncesi `PENDING_LABEL` | | ⏳ | |
| Warm-up: 2019-07-04 öncesi slotlar `is_warmup` | | ⏳ | |
| Kabul: 3 hücrenin n_30d'si bağımsız Hive sorgusuyla aynı | | ⏳ | |
| Kabul: revizyon fixture'ları (M2.9 → M3.1, hücre değiştiren olay) | | ⏳ | `fixtures/revision_m29_to_m31.csv`, `fixtures/revision_moves_cell.csv` |
| Kabul: 2018 ve 2019 Brier + Brier skill, 2019 için 10 kutulu kalibrasyon grafiği | | ⏳ | sadece olgun etiketler |
| Kabul: Ridgecrest hücresi 4–17 Temmuz grafiği, M6.4 ve M7.1 işaretli + yorum paragrafı | | ⏳ | |

## UC4 — Erken büyüklük ve alarm gecikmesi (10)
| İş | Sahip | Durum | Not |
|---|---|---|---|
| Pd / τc (UC1) + özellikler ve tahmin (UC2), zaman alanları | | ✅ | v0 literatür modeli |
| Eğitim satırları: `training_windows` olaylarını aynı UC1+UC2 koduyla bounded koş | | ⏳ | `data/training_windows/` (88 MB, yerelde) |
| Hariç kalan olayları büyüklük ve istasyona göre raporla (pick ±1 s) | | ⏳ | |
| v1 modeli Spark MLlib ile: 2010–2017 eğitim, 2018 doğrulama | | ⏳ | `models/uc4_magnitude/v1.json` |
| MAE 2018 ve 2019 canlı; M≥4 için hit / miss / false alarm | | ⏳ | DISCARDED adaya alarm = false |
| Gecikmeler: scoring ve end-to-end, medyan + p95 | | ⏳ | |
| `--speed 1` pencerelerinde M6.4 ve M7.1 için şehir başına lead time, blind zone şehirleri | | ⏳ | S dalgası 3,5 km/s |
| Gecikme bütçesi L=1s ve 5s için; büyük depremlerde düşük tahmin var mı | | ⏳ | |

## ML platformu (Kappa puanının parçası)
| İş | Sahip | Durum | Not |
|---|---|---|---|
| JSON model formatı + tek skorlama fonksiyonu (`pulse/ml.py`) | | ✅ | |
| Ortak tablolar `model_name` kolonlu: training set, registry, predictions, labels, evaluation | | ⏳ | |
| Gecikmeli etiket join'i: etiket gelince ve değişince yeniden değerlendir | | ⏳ | |
| Eğitim ve canlıda aynı özellik fonksiyonları, point-in-time training set | | 🟡 | UC4 hazır, UC3 yok |

## Deneyler (Kappa 15 · Robustness 20)
| # | İş | Sahip | Durum | Not |
|---|---|---|---|---|
| 1 | Reconciliation: 14 gün live vs bounded, her farkı sınıflandır | | 🟡 | Dev günü birebir aynı; tam veri ⛔ |
| 2 | Late-data: bir gün `--jitter 0/5` × L=1s/5s, tetik / aday / geç chunk sayıları | | ⏳ | Dev tier'da yapılabilir |
| 3 | v2: tetik eşiği 4,0 → 3,5 (`config/rules/v2.json`), bir modelin v2'si + yeni varsayılanlı alan; Hive'da karşılaştırma, switch / rollback, Avro şema çözümleme | | ⏳ | topic `seis.triggers.v2` hazır |
| 4 | Fault tolerance: M7.1 saatinde job'u öldür, yeniden başlat; kayıp / tekrar yok, recovery süresi | | ⏳ | |
| 5 | Performans: 14 gün `--speed max`, paralellik 1/2/4; `--speed 1` gecikmeleri; Avro vs Parquet boyut ve sorgu süresi | | ⏳ | |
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

"""UC4 eğitim satırları: UC1+UC2 çıktısı (aday + P özellikleri) -> katalog büyüklüğüyle etiketli satır.

Saf Python; jobs/train_uc4.py ve scripts/uc4_preview.py aynı fonksiyonları kullanır.
Özellikler yalnızca dalga formundan gelir (pulse.uc2.uc4_features). Katalog ve pick'ler burada sadece
etiket ve eleme içindir:
  * aday, ilk 3 istasyonundan en çoğunun pick'iyle (±tol) eşleşen olaya aittir,
  * bir olayın satırı, zamanca İLK adayıdır (sonrakiler aynı olayın uzak istasyon grupları),
    Sonraki adaylara geçilmez: uzak istasyonlardan geldikleri için 2018 doğrulamasında hatayı artırdılar,
  * ilk 3 istasyonun hepsinin tetiği o olayın P pick'ine ±tol yakın değilse olay elenir.
"""
from __future__ import annotations

import bisect
from collections import Counter, defaultdict
from typing import Dict, List, Optional, Tuple

FEATURES = ["mean_log10_pd", "mean_tauc", "mean_log_dist"]
PICK_TOL_MS = 1000
MAG_BINS = [(2.5, 3.0), (3.0, 3.5), (3.5, 4.0), (4.0, 10.0)]
REASONS = ("no_window", "no_candidate", "pick_mismatch", "no_features")


def split_of(origin_ms: int, train_end_ms: int, val_end_ms: int) -> Optional[str]:
    """Zamana göre bölme: 2010-2017 train, 2018 val. Dışında kalan None."""
    return "train" if origin_ms < train_end_ms else "val" if origin_ms < val_end_ms else None


def training_rows(candidates: List[dict], predictions: List[dict], triggers: List[dict], index: List[dict],
                  tol_ms: int = PICK_TOL_MS) -> Tuple[List[dict], List[dict]]:
    """candidates: PRELIMINARY kayıtları (candidate_id, first_trigger_event_ms, stations: ilk 3),
    predictions: {entity_id, features}, triggers: TRIGGER_ON {seed_id, trigger_event_ms},
    index: training_windows/index.csv satırları. Döner: (satırlar, elenenler); her olay tam birinde yer alır."""
    events: Dict[str, dict] = {}
    picks = defaultdict(list)  # seed -> [(pick_ms, event_id)]
    for r in index:
        e = events.setdefault(r["event_id"], {"event_id": r["event_id"], "origin_ms": int(r["origin_ms"]),
                                              "magnitude": float(r["magnitude"]), "ok": False})
        if r["status"] == "ok":
            e["ok"] = True
            picks[r["seed_id"]].append((int(r["pick_ms"]), r["event_id"]))
    ons = defaultdict(list)
    for t in triggers:
        ons[t["seed_id"]].append(int(t["trigger_event_ms"]))
    for xs in ons.values():
        xs.sort()
    feats = {p["entity_id"]: p["features"] for p in predictions}

    first: Dict[str, tuple] = {}  # event_id -> (aday, pick'i tutmayan istasyonlar)
    for c in sorted(candidates, key=lambda c: (c["first_trigger_event_ms"], c["candidate_id"])):
        hits = {}
        for s in c["stations"][:3]:
            # adaya giren tetik: istasyonun ilk tetikten itibaren ilk TRIGGER_ON'u (association kuralı)
            xs = ons[s]
            k = bisect.bisect_left(xs, c["first_trigger_event_ms"])
            hits[s] = {e for p, e in picks[s] if k < len(xs) and abs(xs[k] - p) <= tol_ms}
        votes = Counter(e for es in hits.values() for e in es)
        if not votes:
            continue  # hiçbir pick'e uymayan aday (pencere gürültüsü ya da katalog dışı olay)
        eid = min(votes, key=lambda e: (-votes[e], e))
        if eid not in first:
            first[eid] = (c, [s for s, es in hits.items() if eid not in es])

    rows, excluded = [], []
    for eid, e in sorted(events.items(), key=lambda kv: (kv[1]["origin_ms"], kv[0])):
        base = {k: e[k] for k in ("event_id", "origin_ms", "magnitude")}
        c, bad = first.get(eid, (None, []))
        if c is None:
            excluded.append(dict(base, reason="no_candidate" if e["ok"] else "no_window", stations=[]))
        elif bad:
            excluded.append(dict(base, reason="pick_mismatch", stations=bad))
        elif c["candidate_id"] not in feats:
            excluded.append(dict(base, reason="no_features", stations=list(c["stations"][:3])))
        else:
            rows.append(dict(base, candidate_id=c["candidate_id"], first_trigger_event_ms=c["first_trigger_event_ms"],
                             stations=list(c["stations"][:3]), features=dict(feats[c["candidate_id"]])))
    return rows, excluded


def exclusion_report(rows: List[dict], excluded: List[dict]) -> dict:
    """Elenen olaylar büyüklük aralığına ve (varsa) sorunlu istasyona göre."""
    by_mag = {}
    for lo, hi in MAG_BINS:
        ex = [x for x in excluded if lo <= x["magnitude"] < hi]
        by_mag[f"M{lo:g}+" if hi >= 10 else f"M{lo:g}-{hi:g}"] = {
            "used": sum(lo <= r["magnitude"] < hi for r in rows), "excluded": len(ex),
            **{k: sum(x["reason"] == k for x in ex) for k in REASONS}}
    st = Counter((s, x["reason"]) for x in excluded for s in x["stations"])
    by_station = defaultdict(dict)
    for (s, reason), n in sorted(st.items()):
        by_station[s][reason] = n
    return {"events": len(rows) + len(excluded), "used": len(rows), "excluded": len(excluded),
            "by_magnitude": by_mag, "by_station": dict(by_station)}


def magnitude_metrics(pairs: List[Tuple[float, float]], baseline: float, threshold: float = 4.0) -> dict:
    """pairs: (tahmin, gerçek). Baseline = eğitim ortalamasını herkese veren tahmin."""
    if not pairs:
        return {"n": 0}
    n = len(pairs)
    big = [(p, m) for p, m in pairs if m >= threshold]
    return {"n": n, "mae": sum(abs(p - m) for p, m in pairs) / n,
            "mae_baseline": sum(abs(baseline - m) for _, m in pairs) / n,
            "hits": sum(p >= threshold for p, _ in big), "misses": sum(p < threshold for p, _ in big),
            "false_alarms": sum(p >= threshold and m < threshold for p, m in pairs),
            "mean_error_big": (sum(p - m for p, m in big) / len(big)) if big else None}

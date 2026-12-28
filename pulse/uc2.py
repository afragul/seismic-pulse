"""UC2 — association (adaylar) + katalog eşleştirme; UC4 erken büyüklük tahmini de burada tetiklenir.

Tek anahtarlı state (tüm ağ). İki "saat" var:
  * association saati  = tetik akışının heartbeat'i (trig_wm). Tetikler, aday pencerelerinin kapanışı
    ve UC4 bu saatle ilerler; katalog akışını BEKLEMEZ (katalog dakikada bir heartbeat atar, alarmı
    geciktirmesin).
  * eşleştirme saati   = min(trig_wm, cat_wm). Katalog yayınları, "aday eşleşmeye hazır" olayları ve
    24 saat UNMATCHED kontrolleri bu saatle, olay zamanı sırasıyla işlenir.
Her iki saat de yalnızca girdilerin kendisinden türetilir (Spark watermark'ı kullanılmaz), böylece sonuç
batch sınırlarından bağımsızdır: live ve bounded koşu aynı durumu üretir.

Referans kurallar (ödev UC2):
  association: farklı istasyonlardan, ilk tetikten <= 15 s sonra ve ilk istasyona <= 150 km tetikler.
               3. istasyon PRELIMINARY, 4. CONFIRMED; pencere kapanınca >= 4 ise PENDING_VALIDATION,
               3 ise DISCARDED (1-2 istasyonluk gruplar hiç aday olarak görünmez).
               candidate_id = hash(ilk tetik zamanı, ilk istasyon).
  eşleştirme : ilk tetik, köken zamanından 0-30 s sonra ve ilk istasyon merkez üssüne <= 150 km.
               skor = |dt|/30 s + d/150 km, en düşükten açgözlü, bire bir (eşitlikte event_id, candidate_id).
               Değişiklikte etkilenen bağlantılı bileşen yeniden eşleştirilir (açgözlü eşleştirme ayrık
               bileşenlerde bağımsızdır, yani sonuç pencere içindeki global eşleştirmeyle aynıdır).
Durumlar: PRELIMINARY -> CONFIRMED -> PENDING_VALIDATION -> MATCHED | UNMATCHED; PRELIMINARY -> DISCARDED;
          MATCHED -> REVISED (eşleşen olayın yeni versiyonu ya da eşleşme değişti); UNMATCHED -> MATCHED.
"""
from __future__ import annotations

import bisect
import hashlib
import math
from typing import Dict, List, Optional, Tuple

from . import ROOT  # noqa: F401
from . import ml
import seismohelpers as sh

DAY = 86_400_000
RETAIN_MS = 8 * DAY  # revizyonlar 7 güne kadar gelir; 1 gün pay
UC4_WAIT_MS = 120_000  # atılmış adayın P özelliklerini bekleme süresi


def candidate_id(first_ms: int, first_seed: str) -> str:
    return hashlib.sha1(f"{first_ms}|{first_seed}".encode()).hexdigest()[:16]


class Network:
    def __init__(self, stations: Dict[str, Tuple[float, float]], rules: dict, model: Optional[dict],
                 state: Optional[dict] = None):
        self.sta = stations
        r = rules["uc2"]
        self.W, self.R = int(r["assoc_window_ms"]), float(r["assoc_radius_km"])
        self.n_pre, self.n_conf = int(r["preliminary_at"]), int(r["confirmed_at"])
        self.MW, self.MR = int(r["match_window_ms"]), float(r["match_radius_km"])
        self.unmatched_after = int(r["unmatched_after_ms"])
        self.model = model
        s = state or {}
        self.trig_wm: int = s.get("trig_wm", 0)
        self.cat_wm: int = s.get("cat_wm", 0)
        self.assoc_t: int = s.get("assoc_t", 0)       # association saati bu ana kadar işlendi
        self.match_t: int = s.get("match_t", 0)       # eşleştirme saati bu ana kadar işlendi
        self.inbox: List[list] = s.get("inbox", [])    # bekleyen tetikler: [t, seed, tid, rx_wall]
        self.cat_inbox: List[dict] = s.get("cat_inbox", [])
        self.seen: Dict[str, int] = s.get("seen", {})  # tid -> t (tekilleştirme)
        self.feats: Dict[str, dict] = s.get("feats", {})  # tid -> p3s
        self.cands: Dict[str, dict] = s.get("cands", {})
        self.open: List[str] = s.get("open", [])       # penceresi açık adaylar (first_t sırasıyla)
        self.tid2cid: Dict[str, str] = s.get("tid2cid", {})
        self.match_q: List[list] = s.get("match_q", [])  # [t, prio, cid]  (1 = eşleşmeye hazır, 2 = 24 s kontrolü)
        self.events: Dict[str, dict] = s.get("events", {})
        self.pairs: Dict[str, Dict[str, float]] = s.get("pairs", {})  # cid -> {event_id: skor}
        self.epairs: Dict[str, Dict[str, float]] = s.get("epairs", {})  # event_id -> {cid: skor} (ters indeks)
        self.mcands: List[list] = s.get("mcands", [])  # eşleşebilir adaylar, [first_t, cid] sıralı
        self.evidx: List[list] = s.get("evidx", [])    # olaylar, [origin_ms, event_id] sıralı
        self.assign: Dict[str, list] = s.get("assign", {})  # cid -> [event_id, version]
        self.stats: Dict[str, int] = s.get("stats", {"late_triggers": 0, "dup_triggers": 0, "uc4_skipped": 0})

    def to_state(self) -> dict:
        keys = ["trig_wm", "cat_wm", "assoc_t", "match_t", "inbox", "cat_inbox", "seen", "feats", "cands", "open",
                "tid2cid", "match_q", "events", "pairs", "epairs", "mcands", "evidx", "assign", "stats"]
        return {k: getattr(self, k) for k in keys}

    # ================================================================= girdiler
    def on_message(self, m: dict, rx_wall: int = 0):
        """seis.triggers.<rv> ve seis.catalog.feed mesajları (JSON sözlüğü)."""
        t = m.get("type")
        if t == "trigger":
            if m["kind"] != "TRIGGER_ON":
                return
            tid = m["trigger_id"]
            if tid in self.seen:
                self.stats["dup_triggers"] += 1
                return
            self.seen[tid] = m["trigger_event_ms"]
            if m["trigger_event_ms"] < self.assoc_t:
                self.stats["late_triggers"] += 1  # yine de işlenir (açık adaylara girebilir)
            self.inbox.append([m["trigger_event_ms"], m["seed_id"], tid, rx_wall])
        elif t == "p3s":
            if m["trigger_id"] not in self.feats:
                self.feats[m["trigger_id"]] = {"pd": m["pd"], "tauc": m["tauc"], "ready": m["ready_event_ms"],
                                               "arr_wall": m.get("received_wall_ms", 0), "rx_wall": rx_wall}
        elif t == "trig_heartbeat":
            self.trig_wm = max(self.trig_wm, int(m["event_ms"]))
        elif t == "publication":
            self.cat_inbox.append({k: m[k] for k in ("event_id", "version", "available_at_ms", "origin_ms", "lat",
                                                     "lon", "depth_km", "magnitude")})
            self.cat_wm = max(self.cat_wm, int(m["available_at_ms"]))
        elif t in ("heartbeat", "cat_heartbeat"):
            self.cat_wm = max(self.cat_wm, int(m["event_ms"]))
        elif t == "slot_tick":
            self.cat_wm = max(self.cat_wm, int(m["slot_ms"]))

    def step(self, rx_wall: int = 0) -> List[dict]:
        """Saatleri ilerletir; çıkacak kayıtlar: {"type": "candidate"|"prediction", ...}."""
        out: List[dict] = []
        self._assoc_until(self.trig_wm, out)
        self._uc4_pending(out)
        self._match_until(min(self.trig_wm, self.cat_wm, self.assoc_t), out)
        return out

    # ================================================================= association
    def _dist(self, a: str, b: str) -> float:
        (la1, lo1), (la2, lo2) = self.sta[a], self.sta[b]
        return sh.distance_km(la1, lo1, la2, lo2)

    def _emit(self, c: dict, state: str, t: int, out: List[dict]):
        c["state"] = state
        out.append({"type": "candidate", "candidate_id": c["cid"], "state": state,
                    "first_trigger_event_ms": c["first_t"], "stations": list(c["stations"]),
                    "catalog_event_id": c.get("ev"), "catalog_version": c.get("ver"), "event_ms": t,
                    "n_stations": len(c["stations"])})

    def _assoc_until(self, limit: int, out: List[dict]):
        if limit <= self.assoc_t and not any(x[0] <= limit for x in self.inbox):
            return
        due = sorted([x for x in self.inbox if x[0] <= limit], key=lambda x: (x[0], x[1], x[2]))
        self.inbox = [x for x in self.inbox if x[0] > limit]
        i = 0
        while True:
            nxt_close = self.cands[self.open[0]]["first_t"] + self.W if self.open else None
            nxt_trig = due[i][0] if i < len(due) else None
            # tetik, aynı andaki kapanıştan önce (pencere "<= 15 s" kapsayıcı)
            if nxt_trig is not None and (nxt_close is None or nxt_trig <= nxt_close):
                self._on_trigger(*due[i], out)
                i += 1
            elif nxt_close is not None and nxt_close <= limit:
                self._close(self.open.pop(0), nxt_close, out)
            else:
                break
        self.assoc_t = max(self.assoc_t, limit)

    def _on_trigger(self, t: int, seed: str, tid: str, rx_wall: int, out: List[dict]):
        if seed not in self.sta:
            return
        for cid in self.open:
            c = self.cands[cid]
            if c["first_t"] <= t <= c["first_t"] + self.W and seed not in c["stations"] \
                    and self._dist(c["stations"][0], seed) <= self.R:
                c["stations"].append(seed)
                c["tids"].append(tid)
                c["rx"].append(rx_wall)
                n = len(c["stations"])
                if n <= self.n_pre:
                    self.tid2cid[tid] = cid
                if n == self.n_pre:
                    self._emit(c, "PRELIMINARY", t, out)
                elif n == self.n_conf:
                    self._emit(c, "CONFIRMED", t, out)
                return
        cid = candidate_id(t, seed)
        self.cands[cid] = {"cid": cid, "first_t": t, "stations": [seed], "tids": [tid], "rx": [rx_wall],
                           "state": None, "uc4": False, "matched_once": False}
        self.tid2cid[tid] = cid
        bisect.insort(self.open, cid, key=lambda k: (self.cands[k]["first_t"], k))

    def _close(self, cid: str, t: int, out: List[dict]):
        c = self.cands[cid]
        n = len(c["stations"])
        if n >= self.n_conf:
            self._emit(c, "PENDING_VALIDATION", t, out)
            self.match_q.append([t, 1, cid])
            self.match_q.append([c["first_t"] + self.unmatched_after, 2, cid])
        elif n == self.n_pre:
            # DISCARDED: UC4 tahmini henüz çıkmadıysa P özellikleri gelene kadar kısa süre tutulur
            # (DISCARDED adaylardaki alarmlar yanlış alarm sayılır, yani tahmin yine de yayılmalı)
            self._emit(c, "DISCARDED", t, out)
            if c["uc4"]:
                self._drop(cid)
        else:
            self._drop(cid)

    def _drop(self, cid: str):
        c = self.cands.pop(cid)
        for tid in c["tids"]:
            self.tid2cid.pop(tid, None)

    # ================================================================= UC4
    def _uc4_pending(self, out: List[dict]):
        """PRELIMINARY'ye ulaşmış ve ilk 3 istasyonun P özellikleri gelmiş adaylar için tahmin."""
        if self.model is None:
            return
        for c in list(self.cands.values()):
            if c["uc4"] or len(c["stations"]) < self.n_pre:
                continue
            tids = c["tids"][:self.n_pre]
            if not all(t in self.feats for t in tids):
                # özellik hiç gelmezse (boşluk sıfırlaması vb.) aday sonsuza dek beklemesin
                if self.assoc_t > c["first_t"] + UC4_WAIT_MS:
                    self._skip_uc4(c)
                continue
            c["uc4"] = True
            fs = [self.feats[t] for t in tids]
            if any(not (f["pd"] > 0) or not math.isfinite(f["tauc"]) for f in fs):
                self._skip_uc4(c)
                continue
            feats = uc4_features(fs, [self._dist(c["stations"][0], s) for s in c["stations"][1:self.n_pre]])
            pred = ml.score(self.model, feats)
            out.append({"type": "prediction", "entity_id": c["cid"], "features": feats, "prediction": pred,
                        "baseline": float(self.model.get("baseline", float("nan"))),
                        "alerted": bool(pred >= self.model.get("alert_threshold", 4.0)),
                        "alert_tier": ml.alert_tier(self.model, pred),
                        "event_ms": c["first_t"],  # kontrat: ilk tetik zamanı
                        "ready_event_ms": max(f["ready"] for f in fs),
                        "third_chunk_arrival_wall_ms": max(f["arr_wall"] for f in fs),
                        "ready_wall_ms": max([f["rx_wall"] for f in fs] + c["rx"][:self.n_pre]),
                        "first_trigger_event_ms": c["first_t"], "stations": c["stations"][:self.n_pre]})
            if c["state"] == "DISCARDED":
                self._drop(c["cid"])

    def _skip_uc4(self, c: dict):
        c["uc4"] = True
        self.stats["uc4_skipped"] += 1
        if c["state"] == "DISCARDED":
            self._drop(c["cid"])

    # ================================================================= eşleştirme
    def _match_until(self, limit: int, out: List[dict]):
        acts = [[e["available_at_ms"], 0, e] for e in self.cat_inbox if e["available_at_ms"] <= limit]
        self.cat_inbox = [e for e in self.cat_inbox if e["available_at_ms"] > limit]
        acts += [a for a in self.match_q if a[0] <= limit]
        self.match_q = [a for a in self.match_q if a[0] > limit]
        acts.sort(key=lambda a: (a[0], a[1], a[2]["event_id"] if a[1] == 0 else a[2],
                                 a[2]["version"] if a[1] == 0 else 0))
        for t, prio, x in acts:
            if prio == 0:
                self._apply_publication(x, t, out)
            elif prio == 1:
                if x in self.cands:
                    self._add_cand_pairs(x)
                    self._rematch({"c:" + x}, t, out)
            elif prio == 2:
                c = self.cands.get(x)
                if c and x not in self.assign and c["state"] == "PENDING_VALIDATION":
                    self._emit(c, "UNMATCHED", t, out)
        if limit > self.match_t:
            self.match_t = limit
            self._prune()

    def _set_pair(self, cid: str, eid: str, score: Optional[float]):
        if score is None:
            if self.pairs.get(cid, {}).pop(eid, None) is not None:
                self.epairs.get(eid, {}).pop(cid, None)
        else:
            self.pairs.setdefault(cid, {})[eid] = score
            self.epairs.setdefault(eid, {})[cid] = score

    def _apply_publication(self, e: dict, t: int, out: List[dict]):
        eid = e["event_id"]
        old = self.events.get(eid)
        if old is not None and old["version"] >= e["version"]:
            return  # aynı yayın tekrar geldi ya da eski versiyon
        touched = {"e:" + eid}
        if old is not None:  # eski konum/zamanla kurulmuş çiftler silinir
            for cid in list(self.epairs.get(eid, {})):
                self._set_pair(cid, eid, None)
                touched.add("c:" + cid)
            k = bisect.bisect_left(self.evidx, [old["origin_ms"], eid])
            if k < len(self.evidx) and self.evidx[k] == [old["origin_ms"], eid]:
                self.evidx.pop(k)
        self.events[eid] = e
        bisect.insort(self.evidx, [e["origin_ms"], eid])
        # yeni çiftler: ilk tetiği köken + [0, 30 s] aralığında olan eşleşebilir adaylar
        lo = bisect.bisect_left(self.mcands, [e["origin_ms"], ""])
        hi = bisect.bisect_right(self.mcands, [e["origin_ms"] + self.MW, "\uffff"])
        for _ft, cid in self.mcands[lo:hi]:
            sc = self._pair_score(self.cands[cid], e)
            if sc is not None:
                self._set_pair(cid, eid, sc)
                touched.add("c:" + cid)
        self._rematch(touched, t, out)

    def _pair_score(self, c: dict, e: dict) -> Optional[float]:
        dt = c["first_t"] - e["origin_ms"]
        if not (0 <= dt <= self.MW):
            return None
        la, lo = self.sta[c["stations"][0]]
        d = sh.distance_km(la, lo, e["lat"], e["lon"])
        if d > self.MR:
            return None
        return dt / self.MW + d / self.MR

    def _add_cand_pairs(self, cid: str):
        c = self.cands[cid]
        bisect.insort(self.mcands, [c["first_t"], cid])
        lo = bisect.bisect_left(self.evidx, [c["first_t"] - self.MW, ""])
        hi = bisect.bisect_right(self.evidx, [c["first_t"], "\uffff"])
        for _o, eid in self.evidx[lo:hi]:
            sc = self._pair_score(c, self.events[eid])
            if sc is not None:
                self._set_pair(cid, eid, sc)

    def _component(self, seeds: set) -> Tuple[set, set]:
        """Çift grafiğinde seeds'e bağlı tüm aday ve olaylar."""
        cs, es, stack = set(), set(), list(seeds)
        while stack:
            n = stack.pop()
            if n.startswith("c:"):
                cid = n[2:]
                if cid in cs:
                    continue
                cs.add(cid)
                stack += ["e:" + e for e in self.pairs.get(cid, {})]
            else:
                eid = n[2:]
                if eid in es:
                    continue
                es.add(eid)
                stack += ["c:" + c for c in self.epairs.get(eid, {})]
        return cs, es

    def _rematch(self, seeds: set, t: int, out: List[dict]):
        cs, es = self._component(seeds)
        cs |= {cid for cid, (eid, _v) in self.assign.items() if eid in es}
        pairs = sorted((s, eid, cid) for cid in cs for eid, s in self.pairs.get(cid, {}).items())
        new: Dict[str, list] = {}
        used = set()
        for s, eid, cid in pairs:
            if cid not in new and eid not in used:
                new[cid] = [eid, self.events[eid]["version"]]
                used.add(eid)
        for cid in sorted(cs):
            old, nw = self.assign.get(cid), new.get(cid)
            if old == nw:
                continue
            c = self.cands.get(cid)
            if nw is None:
                self.assign.pop(cid, None)
            else:
                self.assign[cid] = nw
            if c is None:
                continue
            c["ev"], c["ver"] = (nw[0], nw[1]) if nw else (None, None)
            if old is None and not c["matched_once"]:
                c["matched_once"] = True
                self._emit(c, "MATCHED", t, out)
            else:
                c["matched_once"] = True
                self._emit(c, "REVISED", t, out)

    # ================================================================= budama
    def _prune(self):
        cut = self.match_t - RETAIN_MS
        while self.mcands and self.mcands[0][0] < cut:
            self.mcands.pop(0)
        old = [cid for cid, c in self.cands.items() if c["first_t"] < cut and cid not in self.open]
        for cid in old:
            c = self.cands.pop(cid)
            for eid in list(self.pairs.get(cid, {})):
                self._set_pair(cid, eid, None)
            self.pairs.pop(cid, None)
            self.assign.pop(cid, None)
            for tid in c["tids"]:
                self.tid2cid.pop(tid, None)
        while self.evidx and self.evidx[0][0] < cut - self.MW:
            _o, eid = self.evidx.pop(0)
            for cid in list(self.epairs.get(eid, {})):
                self._set_pair(cid, eid, None)
            self.epairs.pop(eid, None)
            self.events.pop(eid, None)
        tcut = self.assoc_t - DAY
        self.seen = {k: v for k, v in self.seen.items() if v >= tcut}
        self.feats = {k: v for k, v in self.feats.items() if v["ready"] >= tcut}


def uc4_features(feats: List[dict], dists_km: List[float]) -> Dict[str, float]:
    """UC4 referans özellikleri (eğitimde de aynı fonksiyon): ilk 3 istasyonun log10(Pd) ve tau_c
    ortalamaları + ilk istasyondan 2. ve 3. istasyona log10(1 + d) ortalaması. Katalogdan hiçbir şey yok."""
    return {"mean_log10_pd": sum(math.log10(f["pd"]) for f in feats) / len(feats),
            "mean_tauc": sum(f["tauc"] for f in feats) / len(feats),
            "mean_log_dist": sum(math.log10(1.0 + d) for d in dists_km) / len(dists_km)}

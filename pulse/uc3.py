"""UC3 — Bölge profilleri (140 hücre) ve 7 günlük M>=3 deprem olasılığı tahmini.

Saf Python, Spark'sız iş mantığı. Tek anahtarlı keyed state ('grid'):
  * 140 hücre: 32-37 N, 121-114 W arası 0.5 derece ızgara (kimlik = güneybatı köşe, örn. '35.5_-118.0').
  * Her olay (event_id) en son sürümüyle tutulur; revizyon büyüklük ya da hücre değiştirdiğinde eski
    kayıt güncellenir veya eski hücreden düşer, böylece her deprem tam bir kez sayılır.
  * Slot tick'lerinde (00, 06, 12, 18 UTC) yalnızca available_at <= slot_ms yayınları uygulanır;
    özellikler origin_ms üzerinden hesaplanır.
  * State küçük kalır: 30 günlük özellik penceresi + 7 gün revizyon payı (38 gün) için tüm bölge içi
    olaylar, hours_since_m3 (üst sınır 8760 s = 365 gün) için son 375 günlük M>=3 olayları tutulur.
"""
from __future__ import annotations

import csv
import json
import math
import os
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from . import ROOT  # noqa: F401
from . import ml
import seismohelpers as sh

HOUR = 3_600_000
DAY = 86_400_000
RETAIN_EVENTS_MS = 38 * DAY   # 30 gün pencere + 7 gün revizyon + 1 gün pay
RETAIN_M3_MS = 375 * DAY      # 365 gün (8760 saat) + 7 gün revizyon + 3 gün pay

LAT_MIN, LAT_MAX, LON_MIN, LON_MAX, STEP = 32.0, 37.0, -121.0, -114.0, 0.5
ALL_CELLS: List[str] = [
    f"{LAT_MIN + i * STEP:.1f}_{LON_MIN + j * STEP:.1f}"
    for i in range(int(round((LAT_MAX - LAT_MIN) / STEP)))
    for j in range(int(round((LON_MAX - LON_MIN) / STEP)))
]

FEATURE_NAMES: List[str] = [
    "n_1d", "n_7d", "n_30d", "n_m3_30d",
    "max_mag_7d", "hours_since_m3", "rate_ratio_7d", "fault_km",
]

DEFAULT_UC3_RULES = {
    "min_mag": 1.5,
    "target_mag": 3.0,
    "max_hours_since_m3": 8760.0,
    "horizon_days": 7,
    "label_cutoff_days": 14,
    "warmup_end": "2019-07-04T00:00:00Z",
    "rate_floor_weekly": 1e-3,
}


def iso_ms(s: str) -> int:
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def cell_id(lat: float, lon: float) -> Optional[str]:
    """scorer.py ve regions.geojson ile birebir aynı ızgara kimliği."""
    if not (LAT_MIN <= lat < LAT_MAX and LON_MIN <= lon < LON_MAX):
        return None
    la = LAT_MIN + int((lat - LAT_MIN) // STEP) * STEP
    lo = LON_MIN + int((lon - LON_MIN) // STEP) * STEP
    return f"{la:.1f}_{lo:.1f}"


def _clip_segment_to_grid(lon1: float, lat1: float, lon2: float, lat2: float,
                          acc: Dict[str, float]) -> None:
    """Bir fay segmentini 0.5 derecelik ızgara çizgilerinde kesip her parçayı kendi hücresine ekler."""
    ts = {0.0, 1.0}
    dlat, dlon = lat2 - lat1, lon2 - lon1
    if abs(dlat) > 1e-12:
        k0 = math.floor(min(lat1, lat2) / STEP)
        k1 = math.ceil(max(lat1, lat2) / STEP)
        for k in range(k0, k1 + 1):
            t = (k * STEP - lat1) / dlat
            if 0.0 < t < 1.0:
                ts.add(t)
    if abs(dlon) > 1e-12:
        k0 = math.floor(min(lon1, lon2) / STEP)
        k1 = math.ceil(max(lon1, lon2) / STEP)
        for k in range(k0, k1 + 1):
            t = (k * STEP - lon1) / dlon
            if 0.0 < t < 1.0:
                ts.add(t)
    pts = sorted(ts)
    for t0, t1 in zip(pts, pts[1:]):
        if t1 - t0 <= 1e-12:
            continue
        tm = 0.5 * (t0 + t1)
        c = cell_id(lat1 + tm * dlat, lon1 + tm * dlon)
        if c is not None:
            acc[c] = acc.get(c, 0.0) + sh.distance_km(
                lat1 + t0 * dlat, lon1 + t0 * dlon,
                lat1 + t1 * dlat, lon1 + t1 * dlon,
            )


def _iter_linestrings(geom: dict):
    gtype = geom.get("type")
    coords = geom.get("coordinates") or []
    if gtype == "LineString":
        yield coords
    elif gtype == "MultiLineString":
        for line in coords:
            yield line
    elif gtype == "GeometryCollection":
        for g in geom.get("geometries") or []:
            yield from _iter_linestrings(g)


def load_fault_km(data_dir: Optional[str] = None) -> Dict[str, float]:
    """Her 140 hücre için fault_km sözlüğü. Önce regions.geojson'da hazır alan arar, yoksa faults.geojson'dan hesaplar."""
    base = data_dir or os.path.join(ROOT, "data")
    out = {c: 0.0 for c in ALL_CELLS}

    reg_path = os.path.join(base, "regions.geojson")
    has_prop = False
    if os.path.exists(reg_path):
        with open(reg_path) as f:
            gj = json.load(f)
        for feat in gj.get("features", []):
            props = feat.get("properties") or {}
            cid = props.get("region_cell") or props.get("cell_id") or props.get("id") or feat.get("id")
            if cid in out and "fault_km" in props and props["fault_km"] is not None:
                out[cid] = float(props["fault_km"])
                has_prop = True
    if has_prop:
        return out

    faults_path = os.path.join(base, "faults.geojson")
    if os.path.exists(faults_path):
        with open(faults_path) as f:
            fgj = json.load(f)
        for feat in fgj.get("features", []):
            geom = feat.get("geometry")
            if not geom:
                continue
            for line in _iter_linestrings(geom):
                for a, b in zip(line, line[1:]):
                    _clip_segment_to_grid(float(a[0]), float(a[1]), float(b[0]), float(b[1]), out)
    return out


def compute_cell_stats(catalog_csv: str, start_iso: str = "2000-01-01T00:00:00Z",
                       end_iso: str = "2018-01-01T00:00:00Z",
                       min_mag: float = 1.5, target_mag: float = 3.0) -> Dict[str, dict]:
    """Eğitim dönemi (varsayılan 2000-2017) için hücre başına uzun vadeli oranları hesaplar.

    Dönen sözlük: cell -> {"weekly_m15": float, "daily_m3": float, "base_rate_7d": float}
    """
    t0, t1 = iso_ms(start_iso), iso_ms(end_iso)
    days = (t1 - t0) / DAY
    weeks = days / 7.0
    latest: Dict[str, Tuple[int, int, float, float, float]] = {}
    with open(catalog_csv) as f:
        for r in csv.DictReader(f):
            if r.get("is_slot_tick") == "true":
                continue
            eid = r["event_id"]
            ver = int(r["version"])
            prev = latest.get(eid)
            if prev is None or ver >= prev[0]:
                latest[eid] = (ver, iso_ms(r["origin_time"]), float(r["lat"]),
                               float(r["lon"]), float(r["magnitude"]))
    m15 = {c: 0 for c in ALL_CELLS}
    m3 = {c: 0 for c in ALL_CELLS}
    for _ver, oms, lat, lon, mag in latest.values():
        if not (t0 <= oms < t1):
            continue
        c = cell_id(lat, lon)
        if c is None:
            continue
        if mag >= min_mag:
            m15[c] += 1
        if mag >= target_mag:
            m3[c] += 1
    stats = {}
    for c in ALL_CELLS:
        w = m15[c] / weeks
        lam = m3[c] / days
        stats[c] = {
            "weekly_m15": w,
            "daily_m3": lam,
            "base_rate_7d": base_rate_7d(lam),
        }
    return stats


def base_rate_7d(daily_lambda: float) -> float:
    return 1.0 - math.exp(-7.0 * max(0.0, float(daily_lambda)))


def delayed_label(cell: str, slot_ms: int, m3_origins_by_cell: Dict[str, List[int]],
                  watermark_ms: int, horizon_days: int = 7,
                  cutoff_days: int = 14) -> Tuple[str, Optional[int]]:
    """Gecikmeli etiket kararı.

    cutoff = slot_ms + 14 gün gelmeden asla 0 dönmez: ("PENDING_LABEL", None).
    Olgunlaşınca (slot_ms, slot_ms + 7 gün] aralığında M>=3 varsa ("LABELED", 1), yoksa ("LABELED", 0).
    """
    if watermark_ms < slot_ms + cutoff_days * DAY:
        return "PENDING_LABEL", None
    end_ms = slot_ms + horizon_days * DAY
    for oms in m3_origins_by_cell.get(cell, ()):
        if slot_ms < oms <= end_ms:
            return "LABELED", 1
    return "LABELED", 0


class RegionTracker:
    """Tek anahtarlı UC3 durum makinesi (live ve bounded aynı kodu çalıştırır)."""

    def __init__(self, fault_km: Dict[str, float], rules: Optional[dict] = None,
                 model: Optional[dict] = None, cell_stats: Optional[Dict[str, dict]] = None,
                 warmup_end_ms: Optional[int] = None, state: Optional[dict] = None):
        r = dict(DEFAULT_UC3_RULES)
        if rules and "uc3" in rules:
            r.update(rules["uc3"])
        self.min_mag = float(r["min_mag"])
        self.target_mag = float(r["target_mag"])
        self.max_hours = float(r["max_hours_since_m3"])
        self.rate_floor = float(r["rate_floor_weekly"])
        self.warmup_end_ms = warmup_end_ms if warmup_end_ms is not None else iso_ms(r["warmup_end"])

        self.fault_km = {c: float(fault_km.get(c, 0.0)) for c in ALL_CELLS}
        self.model = model
        self.cell_stats = cell_stats if cell_stats is not None else (model.get("cell_stats", {}) if model else {})

        s = state or {}
        self.wm: int = int(s.get("wm", 0))
        self.processed_t: int = int(s.get("processed_t", 0))
        self.last_slot_ms: int = int(s.get("last_slot_ms", -1))
        self.inbox: List[dict] = s.get("inbox", [])
        self.slot_q: List[int] = s.get("slot_q", [])
        # events: eid -> [version, origin_ms, magnitude, cell_or_empty] (son ~38 gün)
        self.events: Dict[str, list] = s.get("events", {})
        # m3_events: eid -> [version, origin_ms, cell] (son ~375 gün, sadece bölge içi M>=3)
        self.m3_events: Dict[str, list] = s.get("m3_events", {})
        self.stats: Dict[str, int] = s.get("stats", {"publications": 0, "revisions": 0, "duplicates": 0, "slots": 0,"dup_slots":0})

    def to_state(self) -> dict:
        keys = ["wm", "processed_t", "inbox", "slot_q", "events", "m3_events", "stats","last_slot_ms"]
        return {k: getattr(self, k) for k in keys}

    # ================================================================= girdiler
    def on_message(self, m: dict) -> None:
        t = m.get("type")
        if t == "publication":
            avail = int(m["available_at_ms"])
            self.inbox.append({
                "event_id": str(m["event_id"]),
                "version": int(m["version"]),
                "available_at_ms": avail,
                "origin_ms": int(m["origin_ms"]),
                "lat": float(m["lat"]),
                "lon": float(m["lon"]),
                "magnitude": float(m["magnitude"]),
            })
            self.wm = max(self.wm, avail)
        elif t == "slot_tick":
            sm = int(m["slot_ms"])
            if sm <= self.last_slot_ms:
                self.stats["dup_slots"] = self.stats.get("dup_slots", 0) + 1
                return
            self.slot_q.append(sm)
            self.wm = max(self.wm, sm)
        elif t in ("heartbeat", "cat_heartbeat"):
            self.wm = max(self.wm, int(m["event_ms"]))

    def step(self) -> List[dict]:
        """Watermark'a kadar gelen yayınları ve slot tick'leri olay zamanı sırasıyla işler."""
        limit = self.wm
        out: List[dict] = []

        due_pubs = [e for e in self.inbox if e["available_at_ms"] <= limit]
        self.inbox = [e for e in self.inbox if e["available_at_ms"] > limit]

        due_slots = sorted({s for s in self.slot_q if s <= limit})
        self.slot_q = [s for s in self.slot_q if s > limit]

        # prio 0 = publication, prio 1 = slot_tick -> aynı t'deki yayın slottan ÖNCE uygulanır
        acts: List[Tuple[int, int, str, int, object]] = []
        for e in due_pubs:
            acts.append((e["available_at_ms"], 0, e["event_id"], e["version"], e))
        for sm in due_slots:
            acts.append((sm, 1, "", 0, sm))
        acts.sort(key=lambda x: (x[0], x[1], x[2], x[3]))

        for t, prio, _id, _ver, payload in acts:
            if prio == 0:
                self._apply_publication(payload)  # type: ignore[arg-type]
            else:
                self._emit_slot(payload, out)     # type: ignore[arg-type]
            if t > self.processed_t:
                self.processed_t = t

        if limit > self.processed_t:
            self.processed_t = limit
        if due_slots or due_pubs:
            self._prune()
        return out

    # ================================================================= durum güncelleme
    def _apply_publication(self, e: dict) -> None:
        eid = e["event_id"]
        ver = e["version"]
        old = self.events.get(eid)
        old_m3 = self.m3_events.get(eid)
        max_ver = max(old[0] if old is not None else -1, old_m3[0] if old_m3 is not None else -1)
        if ver <= max_ver:
            self.stats["duplicates"] += 1
            return
        if max_ver >= 0:
            self.stats["revisions"] += 1
        self.stats["publications"] += 1

        c = cell_id(e["lat"], e["lon"]) or ""
        oms = e["origin_ms"]
        mag = e["magnitude"]

        # Bölge dışına taşınan revizyonların eski sürümü silinir, boş hücreyle versiyon kaydı tutulur
        if c or old is not None:
            self.events[eid] = [ver, oms, mag, c]
        if c and mag >= self.target_mag:
            self.m3_events[eid] = [ver, oms, c]
        else:
            self.m3_events.pop(eid, None)

    def _emit_slot(self, slot_ms: int, out: List[dict]) -> None:
        if slot_ms <= self.last_slot_ms:
            self.stats["dup_slots"] = self.stats.get("dup_slots", 0) + 1
            return
        self.last_slot_ms = slot_ms
        self.stats["slots"] += 1
        n_1d = {c: 0 for c in ALL_CELLS}
        n_7d = {c: 0 for c in ALL_CELLS}
        n_30d = {c: 0 for c in ALL_CELLS}
        n_m3_30d = {c: 0 for c in ALL_CELLS}
        max_mag_7d = {c: 0.0 for c in ALL_CELLS}
        last_m3: Dict[str, int] = {}

        t1 = slot_ms - DAY
        t7 = slot_ms - 7 * DAY
        t30 = slot_ms - 30 * DAY

        for _ver, oms, mag, c in self.events.values():
            if not c or oms > slot_ms or oms <= t30:
                continue
            if mag >= self.min_mag:
                n_30d[c] += 1
                if oms > t7:
                    n_7d[c] += 1
                    if oms > t1:
                        n_1d[c] += 1
            if oms > t7 and mag > max_mag_7d[c]:
                max_mag_7d[c] = mag
            if mag >= self.target_mag:
                n_m3_30d[c] += 1

        for _ver, oms, c in self.m3_events.values():
            if oms <= slot_ms:
                prev = last_m3.get(c)
                if prev is None or oms > prev:
                    last_m3[c] = oms

        is_warmup = slot_ms < self.warmup_end_ms
        for c in ALL_CELLS:
            lm3 = last_m3.get(c)
            hrs = min(self.max_hours, (slot_ms - lm3) / HOUR) if lm3 is not None else self.max_hours
            cs = self.cell_stats.get(c, {})
            weekly = float(cs.get("weekly_m15", 0.0))
            rate_ratio = 0.0 if n_7d[c] == 0 else n_7d[c] / max(weekly, self.rate_floor)
            fkm = self.fault_km[c]

            feats = {
                "n_1d": float(n_1d[c]),
                "n_7d": float(n_7d[c]),
                "n_30d": float(n_30d[c]),
                "n_m3_30d": float(n_m3_30d[c]),
                "max_mag_7d": float(max_mag_7d[c]),
                "hours_since_m3": float(hrs),
                "rate_ratio_7d": float(rate_ratio),
                "fault_km": float(fkm),
            }
            out.append({
                "type": "profile",
                "region_cell": c,
                "slot_ms": slot_ms,
                "n_1d": n_1d[c],
                "n_7d": n_7d[c],
                "n_30d": n_30d[c],
                "n_m3_30d": n_m3_30d[c],
                "max_mag_7d": max_mag_7d[c],
                "hours_since_m3": hrs,
                "rate_ratio_7d": rate_ratio,
                "fault_km": fkm,
                "is_warmup": is_warmup,
            })
            if self.model is not None:
                br = float(cs["base_rate_7d"]) if "base_rate_7d" in cs else base_rate_7d(float(cs.get("daily_m3", 0.0)))
                pred = ml.score(self.model, feats)
                out.append({
                    "type": "prediction",
                    "entity_id": c,
                    "features": feats,
                    "prediction": pred,
                    "baseline": br,
                    "alerted": None,
                    "is_warmup": is_warmup,
                    "event_ms": slot_ms,
                })

    def _prune(self) -> None:
        ev_cut = self.processed_t - RETAIN_EVENTS_MS
        if ev_cut > 0:
            self.events = {k: v for k, v in self.events.items() if v[1] >= ev_cut}
        m3_cut = self.processed_t - RETAIN_M3_MS
        if m3_cut > 0:
            self.m3_events = {k: v for k, v in self.m3_events.items() if v[1] >= m3_cut}
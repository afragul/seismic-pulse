"""UC1 — tek kanal için: yeniden sıralama, duplicate/geç veri, filtre + STA/LTA, tetikleme, sağlık.

Referans kural build/build_fixtures.py::reference_uc1 ile birebir aynıdır
(fixture testleri bunu doğrular: tests/test_uc1_fixtures.py). Farkı:
  * state JSON'a çevrilebilir küçük bir sözlüktür (Spark ValueState'te saklanır),
  * eşik değerleri rule dosyasından gelir (v2 deneyi için),
  * görülmüş başlangıç zamanları sınırsız büyümez (dedup_memory_ms kadar tutulur),
  * dakikalık istasyon sağlığı ve trigger_id üretir.

Zaman: buradaki her karar olay zamanıyla verilir (_event_ms). Duvar saati (_wall_ms) hiçbir karara girmez;
tek istisna, parçanın geliş saatinin (isteğe bağlı rx_wall_ms) UC4 gecikmesi için p3s kaydına taşınmasıdır.
"""
from __future__ import annotations

import hashlib
from typing import Dict, List, Optional

import numpy as np

from . import ROOT  # noqa: F401  (seismohelpers yolunu ekler)
from . import dsp_fast as fast
import seismohelpers as sh

MINUTE = 60_000
CHUNK_MS = 2_000  # bir parça en fazla 2 s (dakika sınırını bu kadar aşabilir)


def chunk_end_ms(start_ms: int, n_samples: int, fs: float) -> int:
    return start_ms + int(round(n_samples * 1000.0 / fs))


def arrival_wall_ms(received_ms: int, end_ms: int, realtime_offset_ms: Optional[int]) -> int:
    """Parçanın Kafka'ya geliş saati. Kafka timestamp'i olay zamanı olduğundan geliş saati mesajda yoktur; --speed 1'de
    producer parçayı bittiği anda gönderir: bitiş + replay_offset_ms. Offset yoksa Spark'ın parçayı aldığı an kullanılır
    (önceki batch'i beklerken geçen süreyi içermez)."""
    return received_ms if realtime_offset_ms is None else min(received_ms, end_ms + realtime_offset_ms)


def trigger_id(seed_id: str, kind: str, t_ms: int, rule_version: str) -> str:
    return hashlib.sha1(f"{seed_id}|{kind}|{t_ms}|{rule_version}".encode()).hexdigest()[:16]


class Channel:
    """Bir SEED id'nin tüm UC1 durumu. Olaylar sırayla on_chunk/on_time ile verilir,
    her çağrı yayılacak kayıtların listesini döndürür:
      {"type": "trigger", kind, trigger_event_ms, peak_ratio, trigger_id}
      {"type": "late", start_event_ms, n_samples}            (side output)
      {"type": "health", minute_event_ms, chunks, duplicates, chunks_too_late, gap_seconds, mean_delay_ms}
      {"type": "p3s", trigger_id, trigger_event_ms, pd, tauc, ready_event_ms}   (UC4 özellikleri)
          + received_wall_ms: 3 s penceresini tamamlayan parçanın geliş saati (parçada rx_wall_ms varsa)
    p3s: her TRIGGER_ON'dan sonraki ilk 3 s ham hız (counts/duyarlılık) penceresinden Pd ve tau_c.
    Pencere yalnızca o 3 s boyunca tutulur (en çok 300 sayı); boşluk sıfırlaması gelirse pencere bırakılır.
    """
    P_WINDOW_S = 3.0

    def __init__(self, seed_id: str, sensitivity: float, rules: dict, state: Optional[dict] = None):
        self.seed_id = seed_id
        self.sens = float(sensitivity)
        self.rv = rules["rule_version"]
        r = rules["uc1"]
        self.on_thr, self.off_thr = float(r["trigger_on"]), float(r["trigger_off"])
        self.L, self.gap_ms, self.dedup_ms = int(r["lateness_ms"]), int(r["gap_reset_ms"]), int(r["dedup_memory_ms"])
        s = state or {}
        self.buf: Dict[int, dict] = {int(k): v for k, v in s.get("buf", {}).items()}  # start -> {samples, fs}
        self.seen: Dict[int, int] = {int(k): v for k, v in s.get("seen", {}).items()}  # start -> 1
        self.wm: int = s.get("wm", -1)                # bu kanalın gördüğü en ileri olay zamanı
        self.last_end: Optional[int] = s.get("last_end")
        self.bp = sh.SosState(z=s["bp"]) if "bp" in s else sh.bandpass_init()
        self.sl = sh.StaLtaState(**s["sl"]) if "sl" in s else sh.stalta_init()
        self.peak: float = s.get("peak", 0.0)          # tetik açıkken görülen en yüksek oran
        self.health: Dict[int, list] = {int(k): v for k, v in s.get("health", {}).items()}
        self.resets: int = s.get("resets", 0)
        self.pruned_at: int = s.get("pruned_at", 0)   # dedup belleğinin en son budandığı kanal zamanı
        self.caps: list = s.get("caps", [])            # açık 3 s pencereleri: {tid, t, v: [...]}
        self.caps_dropped: int = s.get("caps_dropped", 0)
        # serbest bırakılmış ama sinyal işlemesi henüz yapılmamış parçalar: (start, samples, fs, reset, rx_wall)
        # Kararlar (sıra, duplicate, geç, boşluk) parça gelir gelmez verilir; DSP birleştirilip toplu yapılır.
        self.pending: list = []

    # ------------------------------------------------------------------ state
    def to_state(self) -> dict:
        assert not self.pending, "to_state'ten önce flush_dsp() çağrılmalı"
        return {"buf": {str(k): v for k, v in self.buf.items()}, "seen": {str(k): v for k, v in self.seen.items()},
                "wm": self.wm, "last_end": self.last_end, "bp": self.bp.z,
                "sl": {"sta": self.sl.sta, "lta": self.sl.lta, "n": self.sl.n, "on": self.sl.on},
                "peak": self.peak, "health": {str(k): v for k, v in self.health.items()}, "resets": self.resets,
                "pruned_at": self.pruned_at, "caps": self.caps, "caps_dropped": self.caps_dropped}

    def next_timer_ms(self) -> Optional[int]:
        """Tamponda bekleyen ilk parçanın serbest bırakılacağı olay zamanı (timer için)."""
        if not self.buf:
            return None
        s = min(self.buf)
        return chunk_end_ms(s, len(self.buf[s]["samples"]), self.buf[s]["fs"]) + self.L

    # ------------------------------------------------------------------ health
    def _h(self, minute: int) -> list:
        # [chunks, duplicates, too_late, gap_ms, delay_sum_ms]
        return self.health.setdefault(minute, [0, 0, 0, 0, 0])

    def _flush_health(self, limit: int, out: List[dict]):
        """limit'e kadar tamamen kapanmış dakikaları yayar."""
        for m in sorted(k for k in self.health if k + MINUTE <= limit):
            c, d, late, gap, dsum = self.health.pop(m)
            out.append({"type": "health", "minute_event_ms": m, "chunks": c, "duplicates": d,
                        "chunks_too_late": late, "gap_seconds": gap / 1000.0,
                        "mean_delay_ms": (dsum / c) if c else 0.0})

    # ------------------------------------------------------------------ input
    def on_time(self, event_ms: int) -> List[dict]:
        """Heartbeat ya da motor timer'ı: zamanı ilerletir, sinyale girmez."""
        out: List[dict] = []
        if event_ms > self.wm:
            self.wm = event_ms
        self._release(self.wm, out)
        self._run_dsp(out)
        return out

    def on_chunk(self, chunk: dict, defer: bool = False) -> List[dict]:
        """defer=True: sinyal işlemesini flush_dsp()'ye bırakır (Spark batch'i: çok parça, tek DSP çağrısı).
        Çıktı aynıdır; yalnızca tetiklerin listede çıktığı an değişir."""
        out: List[dict] = []
        s, fs = int(chunk["start_event_ms"]), float(chunk.get("sampling_rate", 100.0))
        n = len(chunk["samples"])
        end = chunk_end_ms(s, n, fs)
        cur_minute = (max(self.wm, 0) // MINUTE) * MINUTE  # tespit anının dakikası
        if s in self.seen:
            self._h(cur_minute)[1] += 1
            return out
        self.seen[s] = 1
        if self.last_end is not None and s < self.last_end:
            self._h(cur_minute)[2] += 1
            out.append({"type": "late", "start_event_ms": s, "n_samples": n})
            return out
        delay = max(0, self.wm - end)  # geldiğinde kanal zamanı bu parçanın sonunu ne kadar geçmişti
        self.buf[s] = {"samples": list(chunk["samples"]), "fs": fs, "delay": delay}
        if chunk.get("rx_wall_ms"):  # parça L kadar tamponda bekler: geliş saati onunla saklanmalı
            self.buf[s]["rx"] = int(chunk["rx_wall_ms"])
        if end > self.wm:
            self.wm = end
        self._release(self.wm, out)
        if not defer:
            self._run_dsp(out)
        return out

    def flush_dsp(self) -> List[dict]:
        out: List[dict] = []
        self._run_dsp(out)
        return out

    def finish(self) -> List[dict]:
        """Bounded koşunun sonu / fixture sonu: her şeyi serbest bırak."""
        out: List[dict] = []
        self._release(float("inf"), out)
        self._run_dsp(out)
        return out

    # ------------------------------------------------------------------ core
    def _release(self, limit, out: List[dict]):
        ready = sorted(k for k, c in self.buf.items()
                       if chunk_end_ms(k, len(c["samples"]), c["fs"]) + self.L <= limit)
        for s in ready:
            c = self.buf.pop(s)
            samples, fs = c["samples"], c["fs"]
            minute = (s // MINUTE) * MINUTE
            h = self._h(minute)
            h[0] += 1
            h[4] += c.get("delay", 0)
            reset = self.last_end is not None and s - self.last_end > self.gap_ms
            if reset:
                self.resets += 1
            if self.last_end is not None and s > self.last_end:
                h[3] += s - self.last_end
            self.pending.append((s, samples, fs, reset, c.get("rx", 0)))
            self.last_end = chunk_end_ms(s, len(samples), fs)
        # sağlık: serbest bırakılan akış bu dakikayı geçtiyse dakika kapanmıştır
        # sağlık: dakika kapanır, ya serbest bırakılan akış dakikanın sonunu geçtiğinde ya da
        # zaman (limit - L - 2 s) geçtiğinde (o dakikaya ait her parça artık serbest bırakılmış olmalı).
        if limit == float("inf"):
            self._flush_health(float("inf"), out)
        else:
            self._flush_health(max(self.last_end or 0, limit - self.L - CHUNK_MS), out)
        # dedup belleğini buda: çok eski başlangıçlar tekrar gelirse "too late" sayılır
        # (kanal zamanı her 60 s ilerlediğinde bir; her parçada budamak çok pahalıydı)
        if self.wm - self.pruned_at >= MINUTE:
            cut = self.wm - self.dedup_ms
            self.seen = {k: v for k, v in self.seen.items() if k >= cut}
            self.pruned_at = self.wm

    def _run_dsp(self, out: List[dict]):
        """Bekleyen parçaları sırayla işler. Sıfırlama (boşluk > 1 s) gelene kadarki ardışık parçalar
        birleştirilip tek filtre/STA-LTA çağrısıyla işlenir; her örneğin zamanı kendi parçasından gelir."""
        i, P = 0, self.pending
        while i < len(P):
            if P[i][3]:  # boşluk > 1 s: filtre ve STA/LTA sıfırlanır; 30 s ısınma recursive_stalta içinde
                self.bp, self.sl = sh.bandpass_init(), sh.stalta_init()
                self.peak = 0.0
                self.caps_dropped += len(self.caps)  # yarım kalan P pencereleri bırakılır
                self.caps = []
            j, fs = i + 1, P[i][2]
            while j < len(P) and not P[j][3] and P[j][2] == fs:
                j += 1
            group = P[i:j]
            x = np.concatenate([np.asarray(g[1], dtype=float) for g in group])
            dt = 1000.0 / fs
            times = np.concatenate([g[0] + np.rint(np.arange(len(g[1])) * dt).astype(np.int64) for g in group])
            v = fast.counts_to_velocity(x, self.sens)
            ratios = fast.recursive_stalta(fast.bandpass(v, self.bp), self.sl, fs)
            n_out = len(out)
            self._triggers(ratios, times, out)
            ends = np.cumsum([len(g[1]) for g in group])
            self._capture(v, times, fs, out, out[n_out:], lambda k: group[int(np.searchsorted(ends, k, side="right"))][4])
            i = j
        self.pending = []

    def _capture(self, v, times, fs: float, out: List[dict], new: List[dict], rx_of):
        """Açık P pencerelerine bu grubun örneklerini ekler; yeni TRIGGER_ON'lar için pencere açar.
        Pencere dolunca Pd ve tau_c hesaplanıp 'p3s' kaydı çıkar. rx_of(k): k. örneği taşıyan parçanın geliş saati."""
        need = int(round(self.P_WINDOW_S * fs))
        idx_of = {int(t): k for k, t in enumerate(times)} if new else {}
        last = {}  # tid -> pencerenin son örneğinin bu gruptaki sırası
        for c in self.caps:  # önceki gruplardan açık kalanlar: baştan devam
            last[c["tid"]] = need - len(c["v"]) - 1
            c["v"].extend(v[: need - len(c["v"])].tolist())
        for tr in new:
            if tr["kind"] == "TRIGGER_ON":
                k = idx_of[tr["trigger_event_ms"]]
                last[tr["trigger_id"]] = k + need - 1
                self.caps.append({"tid": tr["trigger_id"], "t": tr["trigger_event_ms"], "v": v[k:k + need].tolist()})
        still = []
        for c in self.caps:
            if len(c["v"]) >= need:
                pd_m, tauc = sh.pd_tauc(c["v"][:need], fs)
                out.append({"type": "p3s", "trigger_id": c["tid"], "trigger_event_ms": c["t"], "pd": float(pd_m),
                            "tauc": float(tauc), "ready_event_ms": c["t"] + int(round(need * 1000.0 / fs))})
                rx = rx_of(last[c["tid"]])
                if rx:
                    out[-1]["received_wall_ms"] = rx
            else:
                still.append(c)
        self.caps = still

    def _triggers(self, ratios, times, out: List[dict]):
        """seismohelpers.triggers ile aynı mantık (eşikler kuraldan), numpy ile: yalnızca durum
        değişimlerinde Python'a döner. times[i] = i. örneğin olay zamanı (ms)."""
        r = np.asarray(ratios, dtype=float)
        i, n = 0, r.size
        while i < n:
            if not self.sl.on:
                hit = np.flatnonzero(r[i:] > self.on_thr)
                if hit.size == 0:
                    return
                j = i + int(hit[0])
                self.sl.on, self.peak = True, float(r[j])
                out.append(self._trig("TRIGGER_ON", int(times[j]), float(r[j])))
            else:
                hit = np.flatnonzero(r[i:] < self.off_thr)
                if hit.size == 0:
                    self.peak = max(self.peak, float(r[i:].max()))
                    return
                j = i + int(hit[0])
                if j > i:
                    self.peak = max(self.peak, float(r[i:j].max()))
                self.sl.on = False
                out.append(self._trig("TRIGGER_OFF", int(times[j]), self.peak))
                self.peak = 0.0
            i = j + 1

    def _trig(self, kind: str, t: int, ratio: float) -> dict:
        return {"type": "trigger", "kind": kind, "trigger_event_ms": t, "peak_ratio": float(ratio),
                "trigger_id": trigger_id(self.seed_id, kind, t, self.rv)}

"""İki koşunun mantıksal çıktısını deterministik anahtarlarla karşılaştırır (Deney 1: reconciliation).
Duvar saati alanları (emitted_wall_ms vb.) ve dosya sırası yok sayılır.

  python scripts/reconcile.py --export export --a dev-live-002 --b dev-bnd-001
  (mod otomatik: Avro tabloları live, Parquet tabloları bounded koşulardan okunur)

Her use case'in kendi run_id'si vardır: UC1, UC2 (+UC4) ve UC3 koşu çiftleri ayrı ayrı karşılaştırılır.
İki koşuda da satırı olmayan tablo BOŞ yazılır ve "aynı" sayılmaz; hiçbir tabloda satır yoksa çıkış kodu 1'dir.
"""
import argparse
import glob
import math
import os
from datetime import timezone

import fastavro
import pyarrow.parquet as pq


def _num(x, nd=6):
    """None ve NaN aynı değere iner (NaN != NaN olduğu için aksi halde hep fark çıkar)."""
    return None if x is None or math.isnan(x) else round(x, nd)


def _slot_ms(r):
    """Avro'da slot_start_ms (BIGINT), Parquet'te slot_start (UTC TIMESTAMP)."""
    if r.get("slot_start_ms") is not None:
        return r["slot_start_ms"]
    t = r["slot_start"]
    return round((t if t.tzinfo else t.replace(tzinfo=timezone.utc)).timestamp() * 1000)


# candidates: yalnız son durum değil, yaşam döngüsündeki her geçiş (eşleşen olay ve sürümüyle) karşılaştırılır.
TABLES = {
    "triggers": lambda r: (r["trigger_id"], r["seed_id"], r["kind"], r["trigger_event_ms"], round(r["peak_ratio"], 6)),
    "station_health": lambda r: (r["seed_id"], r["minute_event_ms"], r["chunks"], r["duplicates"], r["chunks_too_late"],
                                 round(r["gap_seconds"], 3)),
    "candidates": lambda r: (r["candidate_id"], r["event_ms"], r["state"], r["first_trigger_event_ms"],
                             tuple(r["stations"]), r["catalog_event_id"], r["catalog_version"]),
    "predictions": lambda r: (r["model_name"], r["model_version"], r["entity_id"], r["event_ms"], _num(r["prediction"]),
                              _num(r["baseline"]), r["alerted"], r["is_warmup"], r.get("alert_tier") or "STANDARD",
                              tuple(sorted((k, _num(v)) for k, v in dict(r["features"]).items()))),
    "region_profiles": lambda r: (r["region_cell"], _slot_ms(r), r["n_1d"], r["n_7d"], r["n_30d"], r["n_m3_30d"],
                                  _num(r["max_mag_7d"]), _num(r["hours_since_m3"]), _num(r["rate_ratio_7d"]),
                                  _num(r["fault_km"])),
}


def _parts(path):
    """Partition kolonları (model_name, dt ...) dosyada değil klasör adındadır."""
    return dict(seg.split("=", 1) for seg in path.split(os.sep) if "=" in seg)


def load(export, table, run):
    rows = []
    for sfx in ("avro", "pq"):
        for f in glob.glob(os.path.join(export, "*", f"{table}_{sfx}", "**", f"{run}-b*"), recursive=True):
            recs = []
            if f.endswith(".parquet"):
                recs = pq.read_table(f, partitioning=None).to_pylist()
            elif f.endswith(".avro"):
                with open(f, "rb") as fh:
                    recs = list(fastavro.reader(fh))
            parts = _parts(os.path.relpath(f, export))
            rows += [{**parts, **r} for r in recs]
    return [r for r in rows if r["run_id"] == run]


def compare(export, run_a, run_b, show=5):
    """True: satırı olan her tablo birebir aynı ve en az bir tabloda satır var."""
    ok, seen = True, False
    for t, key in TABLES.items():
        A = [key(r) for r in load(export, t, run_a)]
        B = [key(r) for r in load(export, t, run_b)]
        if not A and not B:
            print(f"{t}: iki koşuda da satır yok -> BOŞ (karşılaştırılmadı)")
            continue
        seen = True
        sa, sb = set(A), set(B)
        same = sa == sb and len(A) == len(sa) and len(B) == len(sb)
        ok &= same
        print(f"{t}: {run_a}={len(A)} {run_b}={len(B)} kopya=({len(A) - len(sa)}, {len(B) - len(sb)}) "
              f"yalnız-{run_a}={len(sa - sb)} yalnız-{run_b}={len(sb - sa)} -> {'AYNI' if same else 'FARKLI'}")
        for x in sorted(sa - sb, key=repr)[:show]:
            print("   yalnız", run_a, x)
        for x in sorted(sb - sa, key=repr)[:show]:
            print("   yalnız", run_b, x)
    if not seen:
        print("Hiçbir tabloda satır bulunamadı: run_id'leri ve --export yolunu kontrol et")
    return ok and seen


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--export", default="export")
    ap.add_argument("--a", required=True)
    ap.add_argument("--b", required=True)
    ap.add_argument("--show", type=int, default=5, help="her farktan kaç örnek gösterilsin")
    a = ap.parse_args()
    raise SystemExit(0 if compare(a.export, a.a, a.b, a.show) else 1)


if __name__ == "__main__":
    main()

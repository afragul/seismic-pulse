"""İki koşunun mantıksal çıktısını deterministik anahtarlarla karşılaştırır (Deney 1: reconciliation).
Duvar saati alanları (emitted_wall_ms vb.) ve dosya sırası yok sayılır.

  python scripts/reconcile.py --export export --a dev-live-002 --b dev-bnd-001
  (mod otomatik: Avro tabloları live, Parquet tabloları bounded koşulardan okunur)
"""
import argparse
import glob
import os

import fastavro
import pyarrow.parquet as pq

TABLES = {
    "triggers": lambda r: (r["trigger_id"], r["seed_id"], r["kind"], r["trigger_event_ms"], round(r["peak_ratio"], 6)),
    "station_health": lambda r: (r["seed_id"], r["minute_event_ms"], r["chunks"], r["duplicates"], r["chunks_too_late"],
                                 round(r["gap_seconds"], 3)),
}


def load(export, table, run):
    rows = []
    for sfx in ("avro", "pq"):
        for f in glob.glob(os.path.join(export, "*", f"{table}_{sfx}", "**", f"{run}-b*"), recursive=True):
            if f.endswith(".parquet"):
                rows += pq.read_table(f).to_pylist()
            elif f.endswith(".avro"):
                with open(f, "rb") as fh:
                    rows += list(fastavro.reader(fh))
    return [r for r in rows if r["run_id"] == run]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--export", default="export")
    ap.add_argument("--a", required=True)
    ap.add_argument("--b", required=True)
    ap.add_argument("--show", type=int, default=5, help="her farktan kaç örnek gösterilsin")
    a = ap.parse_args()
    ok = True
    for t, key in TABLES.items():
        A = [key(r) for r in load(a.export, t, a.a)]
        B = [key(r) for r in load(a.export, t, a.b)]
        sa, sb = set(A), set(B)
        same = sa == sb and len(A) == len(sa) and len(B) == len(sb)
        ok &= same
        print(f"{t}: {a.a}={len(A)} {a.b}={len(B)} kopya=({len(A) - len(sa)}, {len(B) - len(sb)}) "
              f"yalnız-{a.a}={len(sa - sb)} yalnız-{a.b}={len(sb - sa)} -> {'AYNI' if same else 'FARKLI'}")
        for x in sorted(sa - sb)[:a.show]:
            print("   yalnız", a.a, x)
        for x in sorted(sb - sa)[:a.show]:
            print("   yalnız", a.b, x)
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()

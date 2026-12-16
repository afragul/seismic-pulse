"""UC2 kabul kontrolleri: live vs bounded tam mutabakat ve yoğun artçı saati 1-1 eşleşme kontrolü."""
from __future__ import annotations

import argparse
import glob
import os

import fastavro
import pyarrow.parquet as papq

UC4_NAMES = ("eew_magnitude", "uc4_magnitude")  # ikincisi: kontrat adına geçmeden önceki koşular


def load_table(export: str, table: str, run_id: str) -> list:
    rows = []
    base = os.path.join(export, "**", table, "**")
    for f in glob.glob(os.path.join(base, "*.avro"), recursive=True):
        with open(f, "rb") as fh:
            for r in fastavro.reader(fh):
                if r.get("run_id") == run_id:
                    rows.append({**dict(seg.split("=", 1) for seg in f.split(os.sep) if "=" in seg), **r})
    for f in glob.glob(os.path.join(base, "*.parquet"), recursive=True):
        for r in papq.read_table(f).to_pylist():
            if r.get("run_id") == run_id:
                rows.append({**dict(seg.split("=", 1) for seg in f.split(os.sep) if "=" in seg), **r})
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--export", default="export")
    ap.add_argument("--live-run", default="dev-uc2-live-003")
    ap.add_argument("--bnd-run", default="dev-uc2-bnd-003")
    a = ap.parse_args()

    cl = load_table(a.export, "candidates_avro", a.live_run)
    cb = load_table(a.export, "candidates_pq", a.bnd_run)

    def cand_set(rows):
        items = [
            (
                r["candidate_id"], r["state"], int(r["first_trigger_event_ms"]),
                tuple(r["stations"] or []), r.get("catalog_event_id"),
                r.get("catalog_version"), int(r["event_ms"]), int(r["n_stations"]),
            )
            for r in rows
        ]
        return set(items), len(items) - len(set(items))

    sl, dl = cand_set(cl)
    sb, db = cand_set(cb)
    diff_c = len(sl ^ sb)
    st_c = "AYNI" if (diff_c == 0 and dl == 0 and db == 0 and len(sl) > 0) else f"FARKLI ({diff_c})"
    print(f"candidates      : {a.live_run}={len(sl)} {a.bnd_run}={len(sb)} kopya=({dl}, {db}) fark={diff_c} -> {st_c}")

    pl = [r for r in load_table(a.export, "predictions_avro", a.live_run) if r.get("model_name") in UC4_NAMES]
    pb = [r for r in load_table(a.export, "predictions_pq", a.bnd_run) if r.get("model_name") in UC4_NAMES]

    def pred_set(rows):
        items = [
            (
                r["entity_id"], int(r["event_ms"]),
                round(float(r["prediction"]), 8), round(float(r["baseline"]), 8),
                bool(r["alerted"]),
            )
            for r in rows
        ]
        return set(items), len(items) - len(set(items))

    qsl, qdl = pred_set(pl)
    qsb, qdb = pred_set(pb)
    diff_p = len(qsl ^ qsb)
    st_p = "AYNI" if (diff_p == 0 and qdl == 0 and qdb == 0 and len(qsl) > 0) else f"FARKLI ({diff_p})"
    print(f"uc4 predictions : {a.live_run}={len(qsl)} {a.bnd_run}={len(qsb)} kopya=({qdl}, {qdb}) fark={diff_p} -> {st_p}")

    # Yoğun M7.1 artçı saati (2019-07-06 03:00 - 04:00 UTC) 1-1 eşleşme doğrulaması
    t0, t1 = 1562382000000, 1562385600000
    by_cid = {}
    for r in cl:
        by_cid.setdefault(r["candidate_id"], []).append(r)

    busy_cands = [cid for cid, rs in by_cid.items() if t0 <= int(rs[0]["first_trigger_event_ms"]) < t1]
    final_map = {}
    for cid in busy_cands:
        last = max(by_cid[cid], key=lambda x: (int(x["event_ms"]), x["state"]))
        if last["state"] in ("MATCHED", "REVISED"):
            final_map[cid] = last["catalog_event_id"]

    rev_cids = [cid for cid, rs in by_cid.items() if any(r["state"] == "REVISED" for r in rs)]
    late_cids = [
        cid for cid, rs in by_cid.items()
        if any(r["state"] == "UNMATCHED" for r in rs) and any(r["state"] == "MATCHED" for r in rs)
    ]
    print(f"M7.1 saati (03-04 UTC): toplam_aday={len(busy_cands)} | eslesen={len(final_map)} | "
          f"tekil_katalog_olayi={len(set(final_map.values()))} -> "
          f"{'1-1 TAMAM' if len(final_map) == len(set(final_map.values())) else 'CAKISMA VAR'}")
    print(f"REVISED aday sayısı: {len(rev_cids)} | UNMATCHED->MATCHED aday sayısı: {len(late_cids)}")


if __name__ == "__main__":
    main()

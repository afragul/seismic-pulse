"""UC3 kabul kontrolleri: live vs bounded mutabakat, 2019 kalibrasyon grafiği ve Ridgecrest grafiği."""
from __future__ import annotations

import argparse
import csv
import glob
import math
import os
import sys
from datetime import datetime, timezone

import fastavro
import pyarrow.parquet as papq

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
from pulse import uc3  # noqa: E402


def _parts(path: str) -> dict:
    return dict(seg.split("=", 1) for seg in path.split(os.sep) if "=" in seg)


def load_table(export: str, table: str, run_id: str) -> list:
    rows = []
    base = os.path.join(export, "**", table, "**")
    for f in glob.glob(os.path.join(base, "*.avro"), recursive=True):
        with open(f, "rb") as fh:
            for r in fastavro.reader(fh):
                if r.get("run_id") == run_id:
                    rows.append({**_parts(f), **r})
    for f in glob.glob(os.path.join(base, "*.parquet"), recursive=True):
        for r in papq.read_table(f).to_pylist():
            if r.get("run_id") == run_id:
                rows.append({**_parts(f), **r})
    return rows


def ts_to_ms(v) -> int:
    if isinstance(v, int):
        return v
    if v.tzinfo is None:
        v = v.replace(tzinfo=timezone.utc)
    return int(round(v.timestamp() * 1000))


def reconcile_uc3(export: str, live_id: str, bnd_id: str):
    p_live = load_table(export, "region_profiles_avro", live_id)
    p_bnd = load_table(export, "region_profiles_pq", bnd_id)

    def prof_map(rows, ms_key):
        m, dups = {}, 0
        for r in rows:
            k = (r["region_cell"], ts_to_ms(r[ms_key]))
            if k in m:
                dups += 1
            m[k] = (
                int(r["n_1d"]), int(r["n_7d"]), int(r["n_30d"]), int(r["n_m3_30d"]),
                round(float(r["max_mag_7d"]), 6), round(float(r["hours_since_m3"]), 6),
                round(float(r["rate_ratio_7d"]), 6), round(float(r["fault_km"]), 6),
            )
        return m, dups

    ml, dl = prof_map(p_live, "slot_start_ms")
    mb, db = prof_map(p_bnd, "slot_start")
    diff_p = sum(1 for k in (set(ml) | set(mb)) if ml.get(k) != mb.get(k))
    status_p = "AYNI" if (diff_p == 0 and dl == 0 and db == 0 and len(ml) > 0) else f"FARKLI ({diff_p})"
    print(f"region_profiles : {live_id}={len(ml)} {bnd_id}={len(mb)} kopya=({dl}, {db}) fark={diff_p} -> {status_p}")

    pr_live = [r for r in load_table(export, "predictions_avro", live_id) if r.get("model_name") == "forecast_m3_7d"]
    pr_bnd = [r for r in load_table(export, "predictions_pq", bnd_id) if r.get("model_name") == "forecast_m3_7d"]

    def pred_map(rows):
        m, dups = {}, 0
        for r in rows:
            k = (r["entity_id"], int(r["event_ms"]))
            if k in m:
                dups += 1
            m[k] = (round(float(r["prediction"]), 10), round(float(r["baseline"]), 10), bool(r["is_warmup"]))
        return m, dups

    ql, qdl = pred_map(pr_live)
    qb, qdb = pred_map(pr_bnd)
    diff_q = sum(1 for k in (set(ql) | set(qb)) if ql.get(k) != qb.get(k))
    status_q = "AYNI" if (diff_q == 0 and qdl == 0 and qdb == 0 and len(ql) > 0) else f"FARKLI ({diff_q})"
    print(f"predictions     : {live_id}={len(ql)} {bnd_id}={len(qb)} kopya=({qdl}, {qdb}) fark={diff_q} -> {status_q}")

    # İlk canlı slotta en aktif 5 hücreyi yazdır (bağımsız Hive sorgusu için)
    slot0 = uc3.iso_ms("2019-07-04T00:00:00Z")
    top = sorted(((v[2], k[0]) for k, v in mb.items() if k[1] == slot0), reverse=True)[:5]
    print("İlk canlı slot (2019-07-04 00:00 UTC) en yüksek n_30d hücreleri:", top)


def plot_calibration_2019(export: str, assets: str, eval_run: str, out_path: str):
    import matplotlib.pyplot as plt
    sys.path.insert(0, os.path.join(ROOT, "scorer"))
    import scorer  # noqa: E402

    cat = scorer.final_catalog(assets)
    res = scorer.uc3(export, assets, eval_run, cat)["v1/2019"]
    cal = res["calibration"]

    xs = [c["mean_forecast"] for c in cal if c["n"] > 0]
    ys = [c["observed"] for c in cal if c["n"] > 0]
    ns = [c["n"] for c in cal if c["n"] > 0]

    fig, ax = plt.subplots(figsize=(7, 5.5))
    ax.plot([0, 1], [0, 1], "--", color="#888888", label="Mükemmel kalibrasyon (y = x)")
    ax.plot(xs, ys, "o-", color="#4B3B9B", linewidth=2, markersize=7, label="forecast_m3_7d (v1, 2019)")
    for x, y, n in zip(xs, ys, ns):
        ax.annotate(f"n={n}", (x, y), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=8)
    ax.set_xlim(-0.02, 1.03)
    ax.set_ylim(-0.02, 1.03)
    ax.set_xlabel("Ortalama tahmin olasılığı")
    ax.set_ylabel("Gözlenen sıklık (7 günde M ≥ 3)")
    ax.set_title(
        f"UC3 10-Kutulu Kalibrasyon — 2019 ({eval_run})\n"
        f"Brier={res['brier']:.5f} · Base={res['brier_base_rate']:.5f} · BSS={res['brier_skill']:.4f}"
    )
    ax.grid(True, alpha=0.3)
    ax.legend(loc="lower right")
    fig.tight_layout()
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    fig.savefig(out_path, dpi=180)
    plt.close(fig)
    print(f"Kaydedildi: {out_path}")


def plot_ridgecrest(export: str, assets: str, live_run: str, out_path: str):
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt

    cell = "35.5_-118.0"
    t0, t1 = uc3.iso_ms("2019-07-04T00:00:00Z"), uc3.iso_ms("2019-07-18T00:00:00Z")
    rows = [
        r for r in load_table(export, "predictions_avro", live_run)
        if r.get("model_name") == "forecast_m3_7d"
        and r["entity_id"] == cell
        and not r["is_warmup"]
        and t0 <= r["event_ms"] < t1
    ]
    rows.sort(key=lambda r: r["event_ms"])

    # Katalogdan M6.4 ve M7.1 olaylarının kesin origin zamanlarını al
    latest = {}
    with open(os.path.join(assets, "catalog_feed.csv")) as f:
        for r in csv.DictReader(f):
            if r["is_slot_tick"] == "true":
                continue
            eid, ver = r["event_id"], int(r["version"])
            if eid not in latest or ver >= latest[eid][0]:
                latest[eid] = (ver, uc3.iso_ms(r["origin_time"]), float(r["lat"]), float(r["lon"]), float(r["magnitude"]))
    big = sorted(
        [(mag, oms, eid) for eid, (_v, oms, la, lo, mag) in latest.items()
         if t0 <= oms < t1 and uc3.cell_id(la, lo) == cell and mag >= 6.0],
        key=lambda x: x[1],
    )

    times = [datetime.fromtimestamp(r["event_ms"] / 1000, tz=timezone.utc) for r in rows]
    preds = [r["prediction"] for r in rows]
    bases = [r["baseline"] for r in rows]

    fig, ax = plt.subplots(figsize=(10, 4.8))
    ax.plot(times, preds, "o-", color="#2E3A87", linewidth=2, markersize=4, label="forecast_m3_7d (v1)")
    ax.plot(times, bases, "--", color="#7A7A7A", linewidth=1.6, label=f"Base rate ({bases[0]:.3f})")
    colors = ["#D97706", "#B91C1C"]
    for idx, (mag, oms, eid) in enumerate(big):
        dt = datetime.fromtimestamp(oms / 1000, tz=timezone.utc)
        col = colors[idx % len(colors)]
        ax.axvline(dt, color=col, linestyle=":", linewidth=2, label=f"M{mag:.1f} ({dt.strftime('%d Jul %H:%M UTC')})")
    ax.set_ylim(-0.02, 1.05)
    ax.set_ylabel("7 günlük M ≥ 3 olasılığı")
    ax.set_xlabel("UTC Tarih (2019)")
    ax.set_title(f"UC3 Ridgecrest Hücresi ({cell}) — 4–17 Temmuz 2019 ({live_run})")
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%d Jul"))
    ax.xaxis.set_major_locator(mdates.DayLocator(interval=2))
    ax.grid(True, alpha=0.3)
    ax.legend(loc="center right")
    fig.tight_layout()
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    fig.savefig(out_path, dpi=180)
    plt.close(fig)
    print(f"Kaydedildi: {out_path}")

    print("\n--- Ridgecrest (35.5_-118.0) kritik slot değerleri (rapor paragrafı için) ---")
    for mag, oms, eid in big:
        dt = datetime.fromtimestamp(oms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        print(f"Büyük deprem: M{mag:.1f} (event_id={eid}) @ {dt}")
    for r in rows[:16]:
        dt = datetime.fromtimestamp(r["event_ms"] / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
        f = r["features"]
        print(f"  {dt} UTC | p={r['prediction']:.4f} (base={r['baseline']:.4f}) | "
              f"n_1d={int(f['n_1d'])} n_7d={int(f['n_7d'])} n_30d={int(f['n_30d'])} "
              f"n_m3_30d={int(f['n_m3_30d'])} max_mag_7d={f['max_mag_7d']:.1f} hrs_m3={f['hours_since_m3']:.1f}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--export", default="export")
    ap.add_argument("--assets", default="data")
    ap.add_argument("--live-run", default="uc3-live-002")
    ap.add_argument("--bnd-run", default="uc3-bnd-002")
    ap.add_argument("--eval-run", default="uc3-eval-live-003")
    a = ap.parse_args()
    reconcile_uc3(a.export, a.live_run, a.bnd_run)
    plot_calibration_2019(a.export, a.assets, a.eval_run, "docs/uc3_calibration_2019.png")
    plot_ridgecrest(a.export, a.assets, a.live_run, "docs/uc3_ridgecrest_2019_07.png")


if __name__ == "__main__":
    main()

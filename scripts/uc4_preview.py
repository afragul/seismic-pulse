"""UC4 eğitim satırlarının Docker'sız ön izlemesi: aynı pulse/ sınıfları tek süreçte, MLlib yerine numpy.

Yalnızca geliştirme içindir: model dosyası yazmaz, run_id'si yoktur, rapora girmez.
Resmi sonuç: jobs/uc1_job.py + jobs/uc2_job.py + jobs/train_uc4.py.

  python scripts/uc4_preview.py
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from training_producer import ROOT, load_index, training_chunks  # noqa: E402
from pulse import uc4  # noqa: E402
from pulse.config import load_rules  # noqa: E402
from pulse.ml import load_model  # noqa: E402
from pulse.uc1 import Channel  # noqa: E402
from pulse.uc2 import Network  # noqa: E402

TRAIN_END, VAL_END = 1514764800000, 1546300800000  # 2018-01-01, 2019-01-01 UTC


def run_core(index, assets, rules):
    with open(os.path.join(assets, "stations.csv")) as f:
        sta = {r["seed_id"]: r for r in csv.DictReader(f)}
    chans, msgs, n = {}, [], 0

    def keep(seed, out):
        msgs.extend(dict(o, seed_id=seed) for o in out if o["type"] in ("trigger", "p3s"))

    for c in training_chunks(index, assets):
        s = c["seed_id"]
        if s not in chans:
            chans[s] = Channel(s, float(sta[s]["sensitivity_counts_per_m_s"]), rules)
        keep(s, chans[s].on_chunk(c, defer=True))
        n += 1
        if n % 20000 == 0:
            for k, ch in chans.items():
                keep(k, ch.flush_dsp())
    for s, ch in chans.items():
        keep(s, ch.finish())
    net = Network({k: (float(v["lat"]), float(v["lon"])) for k, v in sta.items()}, rules, load_model("eew_magnitude", "v0"))
    for m in msgs:
        net.on_message(m)
    net.on_message({"type": "trig_heartbeat", "event_ms": VAL_END})
    out = net.step()
    return ([o for o in out if o["type"] == "candidate" and o["state"] == "PRELIMINARY"],
            [o for o in out if o["type"] == "prediction"],
            [m for m in msgs if m["type"] == "trigger" and m["kind"] == "TRIGGER_ON"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--assets", default=os.path.join(ROOT, "data"))
    ap.add_argument("--rule-version", default="v1")
    a = ap.parse_args()
    index = load_index(a.assets)
    cands, preds, trigs = run_core(index, a.assets, load_rules(a.rule_version))
    rows, excluded = uc4.training_rows(cands, preds, trigs, index)
    print(json.dumps(uc4.exclusion_report(rows, excluded), indent=1))
    X = np.array([[1.0] + [r["features"][f] for f in uc4.FEATURES] for r in rows])
    y = np.array([r["magnitude"] for r in rows])
    sp = np.array([uc4.split_of(r["origin_ms"], TRAIN_END, VAL_END) for r in rows])
    w = np.linalg.lstsq(X[sp == "train"], y[sp == "train"], rcond=None)[0]
    print("katsayılar:", dict(zip(["intercept"] + uc4.FEATURES, w.round(6).tolist())))
    base = float(y[sp == "train"].mean())
    for s in ("train", "val"):
        print(s, uc4.magnitude_metrics(list(zip((X[sp == s] @ w).tolist(), y[sp == s].tolist())), base))


if __name__ == "__main__":
    main()

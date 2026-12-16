"""UC2: association yaşam döngüsü, katalog eşleştirmesi, scorer ile tutarlılık, batch bağımsızlığı."""
import csv
import json
import os
import random
import sys

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scorer"))
from pulse.config import load_rules  # noqa: E402
from pulse.ml import load_model  # noqa: E402
from pulse.uc2 import Network, candidate_id  # noqa: E402
import seismohelpers as sh  # noqa: E402

STA = {r["seed_id"]: (float(r["lat"]), float(r["lon"])) for r in csv.DictReader(open(os.path.join(ROOT, "data", "stations.csv")))}
DEV = ["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.JRC2..HHZ", "CI.SLA..HHZ"]
T0 = 1562383200000  # 2019-07-06 03:20:00Z
RULES = load_rules("v1")
MODEL = load_model("eew_magnitude", "v0")


def trig(seed, t, kind="TRIGGER_ON"):
    return {"type": "trigger", "trigger_id": f"{seed}|{t}|{kind}", "seed_id": seed, "kind": kind, "trigger_event_ms": t}


def pub(eid, ver, avail, origin, lat=35.77, lon=-117.60, mag=3.0):
    return {"type": "publication", "event_id": eid, "version": ver, "available_at_ms": avail, "origin_ms": origin,
            "lat": lat, "lon": lon, "depth_km": 8.0, "magnitude": mag}


def hb(t):
    return {"type": "trig_heartbeat", "event_ms": t}


def cat_hb(t):
    return {"type": "cat_heartbeat", "event_ms": t}


def run(msgs, batch=1, roundtrip=False):
    """msgs sırayla verilir; her `batch` mesajda bir step(). roundtrip: her step'ten sonra state JSON'a yazılıp okunur."""
    net, out = Network(STA, RULES, MODEL), []
    for i, m in enumerate(msgs):
        net.on_message(m)
        if (i + 1) % batch == 0:
            out += net.step()
            if roundtrip:
                net = Network(STA, RULES, MODEL, json.loads(json.dumps(net.to_state())))
    out += net.step()
    return net, out


def states(out, cid):
    return [(o["state"], o["catalog_event_id"], o["catalog_version"]) for o in out
            if o["type"] == "candidate" and o["candidate_id"] == cid]


def test_lifecycle_match_and_revision():
    ts = [T0 + 1000, T0 + 2500, T0 + 4000, T0 + 6000]
    msgs = [trig(s, t) for s, t in zip(DEV[:4], ts)] + [hb(T0 + 30_000)]
    msgs += [pub("e1", 1, T0 + 120_000, T0 - 2000), cat_hb(T0 + 120_000), hb(T0 + 120_000)]
    msgs += [pub("e1", 2, T0 + 3_600_000, T0 - 1500, mag=3.4), cat_hb(T0 + 3_600_000), hb(T0 + 3_600_000)]
    _, out = run(msgs)
    cid = candidate_id(ts[0], DEV[0])
    assert states(out, cid) == [("PRELIMINARY", None, None), ("CONFIRMED", None, None),
                                ("PENDING_VALIDATION", None, None), ("MATCHED", "e1", 1), ("REVISED", "e1", 2)]


def test_three_stations_discarded_and_two_invisible():
    msgs = [trig(DEV[0], T0), trig(DEV[1], T0 + 3000), trig(DEV[2], T0 + 5000)]
    msgs += [trig(DEV[0], T0 + 100_000), trig(DEV[1], T0 + 101_000), hb(T0 + 200_000)]
    _, out = run(msgs)
    cands = {o["candidate_id"] for o in out if o["type"] == "candidate"}
    assert cands == {candidate_id(T0, DEV[0])}
    assert states(out, candidate_id(T0, DEV[0])) == [("PRELIMINARY", None, None), ("DISCARDED", None, None)]


def test_window_and_same_station():
    # 4. istasyon 15 s'den sonra: aday 3'te kalır; aynı istasyon ikinci kez eklenmez
    msgs = [trig(DEV[0], T0), trig(DEV[1], T0 + 1000), trig(DEV[1], T0 + 2000), trig(DEV[2], T0 + 3000),
            trig(DEV[3], T0 + 15_001), hb(T0 + 60_000)]
    _, out = run(msgs)
    assert states(out, candidate_id(T0, DEV[0]))[-1][0] == "DISCARDED"


def test_unmatched_then_late_catalog_entry():
    ts = [T0, T0 + 1000, T0 + 2000, T0 + 3000]
    day = 86_400_000
    msgs = [trig(s, t) for s, t in zip(DEV[:4], ts)]
    msgs += [hb(T0 + day + 60_000), cat_hb(T0 + day + 60_000)]
    msgs += [pub("late", 1, T0 + day + 120_000, T0 - 3000), cat_hb(T0 + day + 120_000), hb(T0 + day + 120_000)]
    _, out = run(msgs)
    assert [s for s, _, _ in states(out, candidate_id(T0, DEV[0]))][-2:] == ["UNMATCHED", "MATCHED"]


def test_catalog_waits_for_trigger_clock():
    """Katalog yayını tetik saatinden önde olsa bile, eşleştirme tetik saati gelince yapılır (sıra deterministik)."""
    ts = [T0, T0 + 1000, T0 + 2000, T0 + 3000]
    msgs = [pub("e9", 1, T0 + 60_000, T0 - 1000), cat_hb(T0 + 10 * 60_000)]  # katalog çok önde (speed max)
    msgs += [trig(s, t) for s, t in zip(DEV[:4], ts)] + [hb(T0 + 5 * 60_000)]
    _, out = run(msgs)
    assert states(out, candidate_id(T0, DEV[0]))[-1] == ("MATCHED", "e9", 1)


def _busy_scenario(seed=7, n_ev=60):
    """Yoğun artçı saati: 60 olay 30 dakikaya, her olayda istasyonlar P varış sırasıyla tetiklenir; gürültü tetikleri."""
    g = random.Random(seed)
    stations = list(STA)
    msgs, catalog = [], []
    for k in range(n_ev):
        origin = T0 + int(g.uniform(0, 1_800_000))
        lat, lon = 35.77 + g.uniform(-0.4, 0.4), -117.6 + g.uniform(-0.4, 0.4)
        arr = sorted((origin + int(sh.distance_km(lat, lon, *STA[s]) / 6.0 * 1000) + g.randint(0, 400), s)
                     for s in stations if g.random() < 0.5)
        msgs += [trig(s, t) for t, s in arr if t - origin < 20_000]
        catalog.append(pub(f"ev{k:03d}", 1, origin + g.randint(120_000, 600_000), origin, lat, lon))
        if g.random() < 0.3:  # revizyon: konum ve zaman biraz değişir
            catalog.append(pub(f"ev{k:03d}", 2, origin + g.randint(700_000, 3_000_000),
                               origin + g.randint(-800, 800), lat + g.uniform(-0.05, 0.05), lon + g.uniform(-0.05, 0.05)))
    msgs += [trig(g.choice(stations), T0 + int(g.uniform(0, 1_800_000))) for _ in range(80)]  # gürültü
    msgs.sort(key=lambda m: m["trigger_event_ms"])
    catalog.sort(key=lambda m: m["available_at_ms"])
    # tetikler ve heartbeat'ler tetik akışından, yayınlar katalog akışından: iki akış zaman sırasıyla iç içe
    stream = [(m["trigger_event_ms"], 0, m) for m in msgs]
    stream += [(m["available_at_ms"], 1, m) for m in catalog]
    stream += [(t, 0, hb(t - 7000)) for t in range(T0, T0 + 5_400_000, 5000)]
    stream += [(t, 1, cat_hb(t)) for t in range(T0, T0 + 5_400_000, 60_000)]
    stream.sort(key=lambda x: (x[0], x[1]))
    return [m for _, _, m in stream] + [hb(T0 + 6_000_000), cat_hb(T0 + 6_000_000)]


def final(out):
    best = {}
    rank = {"PRELIMINARY": 0, "CONFIRMED": 1, "PENDING_VALIDATION": 2, "UNMATCHED": 3, "MATCHED": 4, "REVISED": 5,
            "DISCARDED": 6}
    for o in out:
        if o["type"] != "candidate":
            continue
        r = (rank[o["state"]], o["catalog_version"] or 0)
        if o["candidate_id"] not in best or r > best[o["candidate_id"]][0]:
            best[o["candidate_id"]] = (r, o)
    return {k: v[1] for k, v in best.items()}


def latest(out):
    """Adayın en son yayılan satırı = bizim son durum tanımımız."""
    last = {}
    for o in out:
        if o["type"] == "candidate":
            last[o["candidate_id"]] = o
    return last


def test_matches_agree_with_course_scorer():
    """İç eşleştirmemiz (adayların en son satırı) scorer'ın resmi açgözlü eşleştirmesiyle aynı olmalı.
    Not: scorer son durumu (durum sırası, catalog_version) en büyüğü olarak seçer; bir aday iki kez
    REVISED olur ve versiyonlar eşitse ilk satırı alır. Bu belirsizlik raporda belgelenir."""
    import scorer
    msgs = _busy_scenario()
    _, out = run(msgs)
    cands = latest(out)
    evs = {}
    for m in msgs:
        if m["type"] == "publication" and (m["event_id"] not in evs or m["version"] > evs[m["event_id"]]["version"]):
            evs[m["event_id"]] = {"event_id": m["event_id"], "version": m["version"], "origin_ms": m["origin_ms"],
                                  "lat": m["lat"], "lon": m["lon"]}
    official = scorer.official_matches(cands, evs, STA)
    ours = {k: c["catalog_event_id"] for k, c in cands.items() if c.get("catalog_event_id")}
    assert len(official) > 20
    assert ours == official
    # bire bir
    assert len(set(ours.values())) == len(ours)
    ambiguous = sum(1 for k, c in final(out).items() if c["catalog_event_id"] != cands[k]["catalog_event_id"])
    assert ambiguous <= 2  # scorer'ın son-durum seçiminin belirsiz kaldığı adaylar (çift REVISED)


@pytest.mark.parametrize("batch,roundtrip", [(1, True), (7, False), (50, True), (100000, False)])
def test_batching_does_not_change_result(batch, roundtrip):
    msgs = _busy_scenario(seed=3)
    _, ref = run(msgs, batch=1)
    _, out = run(msgs, batch=batch, roundtrip=roundtrip)
    key = lambda o: json.dumps(o, sort_keys=True)  # noqa: E731
    assert sorted(map(key, out)) == sorted(map(key, ref))


def test_uc4_prediction_when_features_complete():
    ts = [T0, T0 + 1000, T0 + 2000]
    msgs = [trig(s, t) for s, t in zip(DEV[:3], ts)]
    msgs += [{"type": "p3s", "trigger_id": f"{s}|{t}|TRIGGER_ON", "pd": 1e-5, "tauc": 0.8, "ready_event_ms": t + 3000,
              "received_wall_ms": 1000 + i} for i, (s, t) in enumerate(zip(DEV[:3], ts))]
    msgs += [hb(T0 + 60_000)]
    _, out = run(msgs)
    preds = [o for o in out if o["type"] == "prediction"]
    assert len(preds) == 1
    p = preds[0]
    assert p["entity_id"] == candidate_id(T0, DEV[0])
    assert p["features"]["mean_log10_pd"] == pytest.approx(-5.0)
    assert p["third_chunk_arrival_wall_ms"] == 1002 and p["event_ms"] == T0
    assert p["ready_event_ms"] == T0 + 5000

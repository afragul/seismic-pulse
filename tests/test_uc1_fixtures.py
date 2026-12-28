"""UC1 kabul testi: 5 sıralama fixture'ı x L = 1 s / 5 s, beklenen tetikler ve sayaçlar."""
import json
import os
import sys

import numpy as np
import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
from pulse.config import load_rules  # noqa: E402
from pulse.uc1 import Channel, arrival_wall_ms  # noqa: E402

FIX = os.path.join(ROOT, "fixtures")
EXPECTED = json.load(open(os.path.join(FIX, "ordering_expected.json")))
CASES = [(name, L) for name in EXPECTED["cases"] for L in ("L=1s", "L=5s")]


def run(name, lateness_ms, roundtrip_state=False, defer=False):
    rules = load_rules("v1", lateness_ms=lateness_ms)
    ch = Channel("CI.CLC..HHZ", EXPECTED["sensitivity"], rules)
    out = []
    with open(os.path.join(FIX, f"ordering_{name}.jsonl")) as f:
        for line in f:
            a = json.loads(line)
            if roundtrip_state:  # her olaydan sonra state'i JSON'a yaz/oku: Spark ValueState'i taklit eder
                out += ch.flush_dsp()
                ch = Channel("CI.CLC..HHZ", EXPECTED["sensitivity"], rules, json.loads(json.dumps(ch.to_state())))
            out += ch.on_time(a["event_ms"]) if a.get("type") == "heartbeat" else ch.on_chunk(a, defer=defer)
    out += ch.finish()
    return ch, out


@pytest.mark.parametrize("name,L", CASES)
@pytest.mark.parametrize("roundtrip,defer", [(False, False), (True, False), (False, True), (True, True)])
def test_ordering_fixture(name, L, roundtrip, defer):
    exp = EXPECTED["cases"][name][L]
    ch, out = run(name, int(L[2]) * 1000, roundtrip, defer)
    trig = [{"kind": o["kind"], "time_ms": o["trigger_event_ms"]} for o in out if o["type"] == "trigger"]
    health = [o for o in out if o["type"] == "health"]
    assert trig == exp["triggers"]
    assert sum(h["duplicates"] for h in health) == exp["duplicates"]
    assert sum(h["chunks_too_late"] for h in health) == exp["too_late"]
    assert sum(1 for o in out if o["type"] == "late") == exp["too_late"]
    assert ch.resets == exp["resets"]
    # her dakika tek bir sağlık satırı
    minutes = [h["minute_event_ms"] for h in health]
    assert len(minutes) == len(set(minutes))


@pytest.mark.parametrize("roundtrip,defer", [(False, False), (True, True)])
def test_p3s_features_match_independent_computation(roundtrip, defer):
    """UC4 özellikleri: TRIGGER_ON'dan sonraki 300 ham hız örneğinden Pd ve tau_c (seismohelpers.pd_tauc)."""
    import seismohelpers as sh
    ch, out = run("in_order", 5000, roundtrip, defer)
    p3 = [o for o in out if o["type"] == "p3s"]
    on = [o for o in out if o["type"] == "trigger" and o["kind"] == "TRIGGER_ON"]
    assert len(p3) == len(on) == 1 and p3[0]["trigger_id"] == on[0]["trigger_id"]
    xs, ts = [], []
    for line in open(os.path.join(FIX, "ordering_in_order.jsonl")):
        c = json.loads(line)
        if c.get("type") == "heartbeat":
            continue
        xs += c["samples"]
        ts += [c["start_event_ms"] + round(i * 10) for i in range(len(c["samples"]))]
    k = ts.index(p3[0]["trigger_event_ms"])
    pd_ref, tauc_ref = sh.pd_tauc(sh.counts_to_velocity(xs[k:k + 300], EXPECTED["sensitivity"]))
    assert p3[0]["pd"] == pytest.approx(pd_ref, rel=1e-12)
    assert p3[0]["tauc"] == pytest.approx(tauc_ref, rel=1e-12)
    assert p3[0]["ready_event_ms"] == p3[0]["trigger_event_ms"] + 3000
    assert ch.caps == []


@pytest.mark.parametrize("lateness_ms", [1000, 5000])
@pytest.mark.parametrize("defer", [False, True])
@pytest.mark.parametrize("onset_s", [100.0, 100.75, 101.5])
def test_p3s_carries_arrival_of_window_completing_chunk(lateness_ms, defer, onset_s):
    """Parça L kadar tamponda beklese de third_chunk_arrival, pencereyi tamamlayan parçanın gerçek gelişidir."""
    t0, fs, wall = 1_562_000_000_000, 100, 9_000_000_000_000
    x = np.random.default_rng(1).normal(0, 100, 20_000)
    i = int(onset_s * fs)
    t = np.arange(x.size - i) / fs
    x[i:] += 20_000 * np.sin(2 * np.pi * 3 * t) * np.exp(-t / 10)
    ch, p3 = Channel("CI.X..HHZ", 6e8, load_rules("v1", lateness_ms=lateness_ms)), []
    for k in range(100):  # hız 1: parça, bittiği anda gelir
        out = ch.on_chunk({"start_event_ms": t0 + 2000 * k, "sampling_rate": 100.0, "rx_wall_ms": wall + 2000 * (k + 1),
                           "samples": x[200 * k:200 * (k + 1)].astype(int).tolist()}, defer=defer)
        out += ch.flush_dsp()
        ch = Channel("CI.X..HHZ", 6e8, load_rules("v1", lateness_ms=lateness_ms), json.loads(json.dumps(ch.to_state())))
        p3 += [o for o in out if o["type"] == "p3s"]
    assert p3
    for o in p3:
        last_sample = o["ready_event_ms"] - 10 - t0
        assert o["received_wall_ms"] == wall + 2000 * (last_sample // 2000 + 1)


def test_arrival_wall_includes_wait_for_previous_batch():
    assert arrival_wall_ms(50_000, 2_000, 40_000) == 42_000  # --speed 1: parça bittiği anda geldi, 8 s batch bekledi
    assert arrival_wall_ms(50_000, 2_000, None) == 50_000    # diğer hızlarda: Spark'ın aldığı an
    assert arrival_wall_ms(41_000, 2_000, 40_000) == 41_000  # alındığı andan sonra olamaz

"""UC1 kabul testi: 5 sıralama fixture'ı x L = 1 s / 5 s, beklenen tetikler ve sayaçlar."""
import json
import os
import sys

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
from pulse.config import load_rules  # noqa: E402
from pulse.uc1 import Channel  # noqa: E402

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

"""UC4 eğitim satırları: etiketleme, pick onayı, eleme nedenleri, zamana göre bölme."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from pulse import uc4  # noqa: E402
from scripts.training_producer import trim  # noqa: E402

F = {"mean_log10_pd": -5.0, "mean_tauc": 0.8, "mean_log_dist": 1.2}
S = ["A", "B", "C"]


def idx(eid, t, mag=3.0, stations=S, status="ok"):
    return [{"event_id": eid, "seed_id": s, "pick_ms": str(t + 1000 * i), "origin_ms": str(t - 2000),
             "magnitude": str(mag), "status": status} for i, s in enumerate(stations)]


def cand(cid, t, stations=S):
    return {"candidate_id": cid, "first_trigger_event_ms": t, "stations": list(stations)}


def trigs(t, offsets=(0, 1000, 2000)):
    return [{"seed_id": s, "trigger_event_ms": t + o} for s, o in zip(S, offsets)]


def test_confirmed_event_gives_one_labelled_row():
    rows, ex = uc4.training_rows([cand("c", 100050)], [{"entity_id": "c", "features": F}], trigs(100050), idx("e", 100000))
    assert not ex and len(rows) == 1
    assert (rows[0]["event_id"], rows[0]["magnitude"], rows[0]["features"]) == ("e", 3.0, F)


def test_first_candidate_wins_and_noise_is_ignored():
    cs = [cand("late", 103000), cand("first", 100050), cand("noise", 50000)]
    tr = trigs(50000) + trigs(100050) + trigs(103000)
    rows, _ = uc4.training_rows(cs, [{"entity_id": c["candidate_id"], "features": F} for c in cs], tr, idx("e", 100000))
    assert [r["candidate_id"] for r in rows] == ["first"]


def test_event_whose_first_candidate_has_early_noise_is_excluded():
    cs = [cand("noisy", 90000, ["C", "A", "B"]), cand("clean", 100000)]
    tr = [{"seed_id": "C", "trigger_event_ms": 90000}] + trigs(100000)
    rows, ex = uc4.training_rows(cs, [{"entity_id": c["candidate_id"], "features": F} for c in cs], tr, idx("e", 100000))
    assert not rows and (ex[0]["reason"], ex[0]["stations"]) == ("pick_mismatch", ["C"])


@pytest.mark.parametrize("last_offset,used", [(3000, True), (3001, False)])
def test_pick_tolerance_is_one_second(last_offset, used):
    rows, ex = uc4.training_rows([cand("c", 100000)], [{"entity_id": "c", "features": F}],
                                 trigs(100000, (0, 1000, last_offset)), idx("e", 100000))
    assert bool(rows) is used
    if not used:
        assert (ex[0]["reason"], ex[0]["stations"]) == ("pick_mismatch", ["C"])


def test_every_event_is_used_or_excluded_with_reason():
    index = idx("nocand", 100000) + idx("nofeat", 900000, mag=4.2) + idx("nofile", 1900000, status="no_file")
    rows, ex = uc4.training_rows([cand("c", 900000)], [], trigs(900000), index)
    assert {x["event_id"]: x["reason"] for x in ex} == {"nocand": "no_candidate", "nofeat": "no_features", "nofile": "no_window"}
    rep = uc4.exclusion_report(rows, ex)
    assert rep["events"] == 3 and rep["by_magnitude"]["M4+"]["no_features"] == 1
    assert rep["by_station"]["A"] == {"no_features": 1}


def test_split_is_by_time():
    assert [uc4.split_of(t, 10, 20) for t in (9, 10, 19, 20)] == ["train", "val", "val", None]


def test_magnitude_metrics():
    m = uc4.magnitude_metrics([(4.5, 4.0), (3.5, 4.5), (4.1, 3.1)], baseline=3.0)
    assert (m["hits"], m["misses"], m["false_alarms"]) == (1, 1, 1)
    assert m["mae"] == pytest.approx(2.5 / 3) and m["mean_error_big"] == pytest.approx(-0.25)


def test_overlapping_windows_send_each_sample_once():
    c = {"seed_id": "A", "start_event_ms": 1000, "sampling_rate": 100.0, "samples": list(range(200))}
    assert trim(c, 0) is c
    t = trim(c, 1500)
    assert t["start_event_ms"] == 1500 and t["samples"][0] == 50
    assert trim(c, 3000) is None

"""UC3 kabul ve birim testleri (kurs revizyon fixture'ları + batching invariance + delayed labels)."""
import csv
import json
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

from pulse import uc3  # noqa: E402

FIX = os.path.join(ROOT, "fixtures")


def _load_fixture_msgs(name: str):
    msgs = []
    with open(os.path.join(FIX, name)) as f:
        for r in csv.DictReader(f):
            t = uc3.iso_ms(r["available_at"])
            if r["is_slot_tick"] == "true":
                msgs.append({"type": "slot_tick", "slot_ms": t})
            else:
                msgs.append({
                    "type": "publication",
                    "event_id": r["event_id"],
                    "version": int(r["version"]),
                    "available_at_ms": t,
                    "origin_ms": uc3.iso_ms(r["origin_time"]),
                    "lat": float(r["lat"]),
                    "lon": float(r["lon"]),
                    "depth_km": float(r["depth_km"]),
                    "magnitude": float(r["magnitude"]),
                })
    return msgs


def _run_msgs(msgs, model=None, chunk_size=None, warmup_end="2019-07-04T00:00:00Z"):
    fault_km = {c: 0.0 for c in uc3.ALL_CELLS}
    tr = uc3.RegionTracker(fault_km, model=model, warmup_end_ms=uc3.iso_ms(warmup_end))
    out = []
    if chunk_size is None:
        for m in msgs:
            tr.on_message(m)
        out.extend(tr.step())
    else:
        for i in range(0, len(msgs), chunk_size):
            st = json.dumps(tr.to_state())
            tr = uc3.RegionTracker(fault_km, model=model, warmup_end_ms=uc3.iso_ms(warmup_end),
                                   state=json.loads(st))
            for m in msgs[i:i + chunk_size]:
                tr.on_message(m)
            out.extend(tr.step())
    return out, tr


def _profiles_by_slot_cell(out):
    return {(r["slot_ms"], r["region_cell"]): r for r in out if r["type"] == "profile"}


def test_grid_has_140_cells():
    assert len(uc3.ALL_CELLS) == 140
    assert uc3.cell_id(35.7, -117.6) == "35.5_-118.0"
    assert uc3.cell_id(35.49, -117.6) == "35.0_-118.0"
    assert uc3.cell_id(35.52, -117.6) == "35.5_-118.0"
    assert uc3.cell_id(31.9, -117.6) is None


def test_revision_m29_to_m31():
    out, _ = _run_msgs(_load_fixture_msgs("revision_m29_to_m31.csv"))
    prof = _profiles_by_slot_cell(out)
    s12 = uc3.iso_ms("2019-07-08T12:00:00Z")
    s18 = uc3.iso_ms("2019-07-08T18:00:00Z")

    assert prof[(s12, "35.5_-118.0")]["n_1d"] == 1
    assert prof[(s12, "35.5_-118.0")]["n_m3_30d"] == 0
    assert prof[(s12, "35.5_-118.0")]["max_mag_7d"] == 2.9

    assert prof[(s18, "35.5_-118.0")]["n_1d"] == 1
    assert prof[(s18, "35.5_-118.0")]["n_m3_30d"] == 1
    assert prof[(s18, "35.5_-118.0")]["max_mag_7d"] == 3.1
    assert prof[(s18, "35.5_-118.0")]["hours_since_m3"] == 8.0


def test_revision_moves_cell():
    out, _ = _run_msgs(_load_fixture_msgs("revision_moves_cell.csv"))
    prof = _profiles_by_slot_cell(out)
    s12 = uc3.iso_ms("2019-07-08T12:00:00Z")
    s18 = uc3.iso_ms("2019-07-08T18:00:00Z")

    assert prof[(s12, "35.0_-118.0")]["n_1d"] == 1
    assert prof[(s12, "35.5_-118.0")]["n_1d"] == 0

    assert prof[(s18, "35.0_-118.0")]["n_1d"] == 0
    assert prof[(s18, "35.0_-118.0")]["n_m3_30d"] == 0
    assert prof[(s18, "35.5_-118.0")]["n_1d"] == 1
    assert prof[(s18, "35.5_-118.0")]["n_m3_30d"] == 1


def test_duplicate_publication():
    out, tr = _run_msgs(_load_fixture_msgs("duplicate_publication.csv"))
    prof = _profiles_by_slot_cell(out)
    s12 = uc3.iso_ms("2019-07-08T12:00:00Z")

    assert prof[(s12, "35.5_-118.0")]["n_1d"] == 1
    assert prof[(s12, "35.5_-118.0")]["n_m3_30d"] == 1
    assert tr.stats["duplicates"] == 1


def test_batching_invariance_and_scoring():
    dummy_model = {
        "model_name": "forecast_m3_7d",
        "model_version": "v0",
        "type": "logistic",
        "feature_version": "v1",
        "features": uc3.FEATURE_NAMES,
        "coefficients": {"intercept": -2.0, **{f: 0.1 for f in uc3.FEATURE_NAMES}},
        "cell_stats": {"35.5_-118.0": {"weekly_m15": 2.0, "daily_m3": 0.05, "base_rate_7d": uc3.base_rate_7d(0.05)}},
    }
    msgs = _load_fixture_msgs("revision_m29_to_m31.csv")
    out_all, _ = _run_msgs(msgs, model=dummy_model, chunk_size=None)
    out_one, _ = _run_msgs(msgs, model=dummy_model, chunk_size=1)
    assert out_all == out_one
    # Her slotta 140 profil + 140 tahmin -> 2 slot * 280 = 560 kayıt
    assert len(out_all) == 560


def test_warmup_and_delayed_label():
    slot_wu = uc3.iso_ms("2019-07-03T18:00:00Z")
    slot_live = uc3.iso_ms("2019-07-04T00:00:00Z")
    out, _ = _run_msgs([
        {"type": "slot_tick", "slot_ms": slot_wu},
        {"type": "slot_tick", "slot_ms": slot_live},
    ])
    prof = _profiles_by_slot_cell(out)
    assert prof[(slot_wu, "35.5_-118.0")]["is_warmup"] is True
    assert prof[(slot_live, "35.5_-118.0")]["is_warmup"] is False

    # Etiket: t + 14 gün dolmadan asla 0 değil PENDING_LABEL
    m3_by_cell = {"35.5_-118.0": [slot_live + 2 * uc3.DAY]}
    assert uc3.delayed_label("35.5_-118.0", slot_live, m3_by_cell, slot_live + 13 * uc3.DAY) == ("PENDING_LABEL", None)
    assert uc3.delayed_label("35.5_-118.0", slot_live, m3_by_cell, slot_live + 14 * uc3.DAY) == ("LABELED", 1)
    assert uc3.delayed_label("35.0_-118.0", slot_live, m3_by_cell, slot_live + 14 * uc3.DAY) == ("LABELED", 0)


def test_fault_km_loads_if_data_present():
    if os.path.exists(os.path.join(ROOT, "data", "faults.geojson")):
        fkm = uc3.load_fault_km()
        assert len(fkm) == 140
        assert any(v > 0.0 for v in fkm.values())

def test_duplicate_slot_across_batches_ignored():
    s12 = uc3.iso_ms("2019-07-08T12:00:00Z")
    msgs = [
        {"type": "slot_tick", "slot_ms": s12},
        {"type": "slot_tick", "slot_ms": s12},
    ]
    out, tr = _run_msgs(msgs, chunk_size=1)
    assert len([r for r in out if r["type"] == "profile"]) == 140
    assert tr.stats["dup_slots"] == 1
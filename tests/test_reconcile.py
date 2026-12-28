"""Deney 1 karşılaştırıcısı: live Avro ile bounded Parquet, partition kolonları ve fark yakalama."""
import os
import sys
from datetime import datetime, timezone

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from scripts import reconcile  # noqa: E402

CAND = {"candidate_id": "c", "event_ms": 5, "state": "MATCHED", "first_trigger_event_ms": 1, "stations": ["A", "B"],
        "catalog_event_id": "e", "catalog_version": 1}
PRED = {"entity_id": "c", "event_ms": 1, "prediction": 3.0, "baseline": 2.9, "alerted": False, "is_warmup": False}
PROF = {"region_cell": "35.5_-118.0", "n_1d": 1, "n_7d": 2, "n_30d": 3, "n_m3_30d": 0, "max_mag_7d": 2.0,
        "hours_since_m3": 8760.0, "rate_ratio_7d": 1.5, "fault_km": 10.0}
MODEL = "model_name=eew_magnitude/model_version=v1/dt=2019-07-06"
MAP = pa.map_(pa.string(), pa.float64())
T = {str: "string", int: "long", float: "double", bool: "boolean"}


def avro(path, rec, extra=()):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fields = [{"name": k, "type": ["null", T[type(v)]]} for k, v in rec.items() if type(v) in T] + list(extra)
    with open(path, "wb") as f:
        fastavro.writer(f, {"type": "record", "name": "r", "fields": fields}, [rec])


def parquet(path, rec, **types):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.table({k: pa.array([v], types.get(k)) for k, v in rec.items()}), path)


@pytest.fixture
def export(tmp_path):
    e = str(tmp_path)
    st = {"name": "stations", "type": {"type": "array", "items": "string"}}
    ft = {"name": "features", "type": {"type": "map", "values": "double"}}
    slot = datetime(2019, 7, 6, tzinfo=timezone.utc)
    avro(f"{e}/live/candidates_avro/dt=2019-07-06/L-b0-p.avro", {"run_id": "L", **CAND}, [st])
    parquet(f"{e}/bounded/candidates_pq/dt=2019-07-06/B-b0-p.parquet", {"run_id": "B", **CAND})
    avro(f"{e}/live/predictions_avro/{MODEL}/L-b0-p.avro", {"run_id": "L", **PRED, "features": {"x": 1.0, "y": 2.0}}, [ft])
    parquet(f"{e}/bounded/predictions_pq/{MODEL}/B-b0-p.parquet",
            {"run_id": "B", **PRED, "features": [("y", 2.0), ("x", 1.0)]}, features=MAP)
    avro(f"{e}/live/region_profiles_avro/dt=2019-07-06/L-b0-p.avro",
         {"run_id": "L", **PROF, "slot_start_ms": int(slot.timestamp() * 1000)})
    parquet(f"{e}/bounded/region_profiles_pq/dt=2019-07-06/B-b0-p.parquet",
            {"run_id": "B", **PROF, "slot_start": slot.replace(tzinfo=None)})
    return e


def test_live_and_bounded_equal(export, capsys):
    assert reconcile.compare(export, "L", "B")
    assert capsys.readouterr().out.count("AYNI") == 3


@pytest.mark.parametrize("change", [{"catalog_version": 2}, {"state": "REVISED"}, {"catalog_event_id": "z"}])
def test_candidate_difference_is_found(export, change):
    parquet(f"{export}/bounded/candidates_pq/dt=2019-07-06/B-b0-p.parquet", {"run_id": "B", **CAND, **change})
    assert not reconcile.compare(export, "L", "B")


@pytest.mark.parametrize("change", [{"prediction": 3.1}, {"alerted": True}, {"alert_tier": "HIGH"}])
def test_prediction_difference_is_found(export, change):
    parquet(f"{export}/bounded/predictions_pq/{MODEL}/B-b0-p.parquet",
            {"run_id": "B", **PRED, "features": [("x", 1.0), ("y", 2.0)], **change}, features=MAP)
    assert not reconcile.compare(export, "L", "B")


def test_duplicate_row_is_not_equal(export):
    parquet(f"{export}/bounded/candidates_pq/dt=2019-07-06/B-b1-p.parquet", {"run_id": "B", **CAND})
    assert not reconcile.compare(export, "L", "B")


def test_missing_runs_are_not_equal(export):
    assert not reconcile.compare(export, "yok-1", "yok-2")

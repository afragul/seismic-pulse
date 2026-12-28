"""Deney 3: alert_tier alanı (model kademeleri) ve Avro şema çözümlemesi (eski dosya <-> yeni şema)."""
import io
import json
import os
import sys

import fastavro

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from pulse import ROOT, ml  # noqa: E402

OLD = os.path.join(ROOT, "contract", "avro", "predictions_avro.avsc")
NEW = os.path.join(ROOT, "config", "avro", "predictions_avro_v2.avsc")
REC = {"run_id": "r", "entity_id": "c", "features": {"mean_tauc": 0.8}, "prediction": 5.2, "baseline": 2.9,
       "alerted": True, "is_warmup": False, "event_ms": 1, "third_chunk_arrival_wall_ms": 2, "ready_wall_ms": 3,
       "emitted_wall_ms": 4}


def schema(path):
    with open(path) as f:
        return fastavro.parse_schema(json.load(f))


def roundtrip(rec, writer, reader):
    buf = io.BytesIO()
    fastavro.writer(buf, writer, [rec])
    buf.seek(0)
    return next(fastavro.reader(buf, reader))


def test_models_without_tiers_are_standard():
    assert ml.alert_tier(ml.load_model("eew_magnitude", "v1"), 9.0) == ml.DEFAULT_ALERT_TIER


def test_highest_reached_tier_wins():
    m = {"alert_tiers": [{"tier": "SEVERE", "min": 6.0}, {"tier": "HIGH", "min": 5.0}]}
    assert [ml.alert_tier(m, p) for p in (4.99, 5.0, 6.5)] == ["STANDARD", "HIGH", "SEVERE"]


def test_old_file_read_with_new_schema_gets_default():
    assert roundtrip(REC, schema(OLD), schema(NEW)) == {**REC, "alert_tier": ml.DEFAULT_ALERT_TIER}


def test_new_file_read_with_old_schema_drops_field():
    assert roundtrip({**REC, "alert_tier": "HIGH"}, schema(NEW), schema(OLD)) == REC


def test_spark_style_nullable_writer_resolves():
    """Spark kendi şemasıyla (her alan null birleşimi) yazar; okuyucu şeması yine çözümlemeli."""
    w = json.load(open(NEW))
    for f in w["fields"]:
        f.pop("default", None)
        if not isinstance(f["type"], list):
            f["type"] = [f["type"], "null"]
    assert roundtrip({**REC, "alert_tier": "HIGH"}, fastavro.parse_schema(w), schema(NEW))["alert_tier"] == "HIGH"

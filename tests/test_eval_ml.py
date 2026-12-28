"""jobs/eval_ml.py için unit testler: gecikmeli etiket üretimi, revizyon ve metrik hesapları."""
from __future__ import annotations

import os
import sys

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from jobs.eval_ml import (build_eew_labels, build_forecast_labels,  # noqa: E402
                          catalog_as_of, compute_metrics, final_matches, latest_labels)
from pulse.uc3 import cell_id, iso_ms  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-eval-ml")
        .config("spark.ui.enabled", "false")
        # Wi-Fi değişince makine adı eski IP'ye çözülebiliyor; test yalnız yerel adresi kullanır
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_latest_labels_picks_newest_revision(spark):
    rows = [
        ("forecast_m3_7d", "cell_1", 1000, "PENDING_LABEL", None, 10),
        ("forecast_m3_7d", "cell_1", 1000, "LABELED", 0.0, 20),
        ("forecast_m3_7d", "cell_1", 1000, "LABELED", 1.0, 30),
        ("forecast_m3_7d", "cell_2", 1000, "LABELED", 0.0, 15),
    ]
    df = spark.createDataFrame(
        rows,
        ["model_name", "entity_id", "event_ms", "label_status", "label", "evaluated_at_ms"],
    )
    out = {
        r["entity_id"]: (r["label_status"], r["label"], r["evaluated_at_ms"])
        for r in latest_labels(df).collect()
    }
    assert out["cell_1"] == ("LABELED", 1.0, 30)
    assert out["cell_2"] == ("LABELED", 0.0, 15)

    # geçmiş tarihli değerlendirme, daha sonra üretilmiş etiketleri görmez
    past = {r["entity_id"]: (r["label_status"], r["label"]) for r in latest_labels(df, as_of_ms=20).collect()}
    assert past == {"cell_1": ("LABELED", 0.0), "cell_2": ("LABELED", 0.0)}


def test_final_matches_ignores_retracted_match(spark):
    rows = [
        ("kept", "PENDING_VALIDATION", 10, None, None, 1),
        ("kept", "MATCHED", 10, "A", 1, 1),             # aynı anda: eşleşme son durumdur
        ("retracted", "MATCHED", 20, "B", 1, 1),
        ("retracted", "REVISED", 30, None, None, 1),    # eşleşme geri çekildi: B geri gelmemeli
        ("retracted_same_ms", "MATCHED", 40, "C", 1, 1),
        ("retracted_same_ms", "REVISED", 40, None, None, 1),
        ("moved", "MATCHED", 50, "D", 1, 1),
        ("moved", "REVISED", 60, "E", 2, 1),
    ]
    df = spark.createDataFrame(rows, "candidate_id string, state string, event_ms long, catalog_event_id string, "
                                     "catalog_version int, emitted_wall_ms long")
    assert final_matches(df) == {"kept": "A", "moved": "E"}


def test_compute_metrics_forecast_brier_and_pending(spark):
    rows = [
        (0.8, 0.5, "LABELED", 1.0),
        (0.2, 0.5, "LABELED", 0.0),
        (0.6, 0.5, "PENDING_LABEL", None),
        (0.3, 0.5, None, None),
    ]
    df = spark.createDataFrame(
        rows, ["prediction", "baseline", "label_status", "label"]
    )
    m = compute_metrics(df, "forecast_m3_7d", "test")

    assert m["n_mature"] == 2
    assert m["n_pending"] == 2
    assert m["brier"] == pytest.approx(0.04, abs=1e-6)
    assert m["brier_base_rate"] == pytest.approx(0.25, abs=1e-6)
    assert m["brier_skill"] == pytest.approx(1.0 - 0.04 / 0.25, abs=1e-6)
    assert m["mae"] is None
    assert len(m["calibration"]) == 10


def test_compute_metrics_regression_mae(spark):
    rows = [
        (4.2, 0.0, "LABELED", 4.0),
        (5.1, 0.0, "LABELED", 5.5),
        (3.8, 0.0, "PENDING_LABEL", None),
    ]
    df = spark.createDataFrame(
        rows, ["prediction", "baseline", "label_status", "label"]
    )
    m = compute_metrics(df, "eew_magnitude", "test")

    assert m["n_mature"] == 2
    assert m["n_pending"] == 1
    assert m["mae"] == pytest.approx(0.3, abs=1e-6)
    assert m["brier"] is None
    assert m["brier_skill"] is None


def test_build_forecast_labels_pending_mature_and_revision(tmp_path):
    csv_path = tmp_path / "cat.csv"
    csv_path.write_text(
        "available_at,event_id,version,origin_time,lat,lon,depth_km,magnitude,mag_type,is_slot_tick\n"
        "2019-07-05T00:05:00Z,ev1,1,2019-07-05T00:00:00Z,35.7,-117.6,5.0,2.9,ml,false\n"
        "2019-07-20T00:00:00Z,ev1,2,2019-07-05T00:00:00Z,35.7,-117.6,5.0,3.1,ml,false\n"
    )
    c = cell_id(35.7, -117.6)
    slot_ms = iso_ms("2019-07-04T00:00:00Z")

    # T0: 14 gün dolmadan PENDING_LABEL
    cat_t0 = catalog_as_of(str(csv_path), iso_ms("2019-07-10T00:00:00Z"))
    r0 = build_forecast_labels([(c, slot_ms)], cat_t0, iso_ms("2019-07-10T00:00:00Z"))[0]
    assert r0[3] == "PENDING_LABEL" and r0[4] is None

    # T1: 14 gün doldu ama ev1 hâlâ M2.9 -> LABELED 0.0
    cat_t1 = catalog_as_of(str(csv_path), iso_ms("2019-07-19T00:00:00Z"))
    r1 = build_forecast_labels([(c, slot_ms)], cat_t1, iso_ms("2019-07-19T00:00:00Z"))[0]
    assert r1[3] == "LABELED" and r1[4] == 0.0

    # T2: revizyonla ev1 M3.1 oldu -> LABELED 1.0
    cat_t2 = catalog_as_of(str(csv_path), iso_ms("2019-07-21T00:00:00Z"))
    r2 = build_forecast_labels([(c, slot_ms)], cat_t2, iso_ms("2019-07-21T00:00:00Z"))[0]
    assert r2[3] == "LABELED" and r2[4] == 1.0


def test_build_eew_labels_delayed_and_revision(tmp_path):
    csv_path = tmp_path / "cat.csv"
    csv_path.write_text(
        "available_at,event_id,version,origin_time,lat,lon,depth_km,magnitude,mag_type,is_slot_tick\n"
        "2019-07-06T04:00:00Z,ev1,1,2019-07-06T03:20:00Z,35.7,-117.6,5.0,6.9,mw,false\n"
        "2019-07-06T18:00:00Z,ev1,2,2019-07-06T03:20:00Z,35.7,-117.6,5.0,7.1,mw,false\n"
    )
    cand_map = {"c1": "ev1"}
    pred_keys = [("c1", iso_ms("2019-07-06T03:20:01Z")), ("c2", iso_ms("2019-07-06T03:25:00Z"))]

    # T0: katalog henüz gelmemiş
    cat_t0 = catalog_as_of(str(csv_path), iso_ms("2019-07-06T03:30:00Z"))
    r0 = {x[0]: (x[3], x[4]) for x in build_eew_labels(pred_keys, cand_map, cat_t0, iso_ms("2019-07-06T03:30:00Z"))}
    assert r0["c1"] == ("PENDING_LABEL", None)
    assert r0["c2"] == ("PENDING_LABEL", None)

    # T1: v1 geldi (6.9)
    cat_t1 = catalog_as_of(str(csv_path), iso_ms("2019-07-06T12:00:00Z"))
    r1 = {x[0]: (x[3], x[4]) for x in build_eew_labels(pred_keys, cand_map, cat_t1, iso_ms("2019-07-06T12:00:00Z"))}
    assert r1["c1"] == ("LABELED", 6.9)
    assert r1["c2"] == ("PENDING_LABEL", None)

    # T2: revizyon geldi (7.1) ve c2 cutoff sonrası UNMATCHED
    cat_t2 = catalog_as_of(str(csv_path), iso_ms("2019-07-20T00:00:00Z"))
    r2 = {x[0]: (x[3], x[4]) for x in build_eew_labels(pred_keys, cand_map, cat_t2, iso_ms("2019-07-20T00:00:00Z"))}
    assert r2["c1"] == ("LABELED", 7.1)
    assert r2["c2"] == ("UNMATCHED", None)

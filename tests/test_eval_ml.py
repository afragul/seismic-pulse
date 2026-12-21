"""jobs/eval_ml.py için unit testler: gecikmeli etiket join'i ve metrik hesapları."""
from __future__ import annotations

import os
import sys

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from jobs.eval_ml import compute_metrics, latest_labels  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-eval-ml")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_latest_labels_picks_newest_revision(spark):
    rows = [
        ("forecast_m3_7d", "cell_1", 1000, "PENDING_LABEL", None, 10),
        ("forecast_m3_7d", "cell_1", 1000, "LABELED", 0.0, 20),
        ("forecast_m3_7d", "cell_1", 1000, "LABELED", 1.0, 30),  # en güncel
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


def test_compute_metrics_forecast_brier_and_pending(spark):
    rows = [
        # prediction, baseline, label_status, label
        (0.8, 0.5, "LABELED", 1.0),       # (0.8-1)^2 = 0.04 | base: 0.25
        (0.2, 0.5, "LABELED", 0.0),       # (0.2-0)^2 = 0.04 | base: 0.25
        (0.6, 0.5, "PENDING_LABEL", None),
        (0.3, 0.5, None, None),           # etiket henüz gelmemiş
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
        (4.2, 0.0, "LABELED", 4.0),       # |0.2|
        (5.1, 0.0, "LABELED", 5.5),       # |0.4|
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
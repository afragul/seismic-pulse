"""Ortak ML platformu: gecikmeli etiket join'i ve yeniden değerlendirme job'ı.

predictions_pq ile ml_labels_pq tablolarını (model_name, entity_id, event_ms)
üzerinden en güncel etiket sürümüyle (evaluated_at_ms) birleştirir ve
ml_evaluation_pq tablosuna güncel metrikleri yazar.

Çalıştırma:
  scripts/submit.sh jobs/eval_ml.py --run-id eval-ml-001 --model-name forecast_m3_7d --model-version v1
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from pyspark.sql import Window, functions as F  # noqa: E402
from pyspark.sql.types import (DoubleType, LongType, StringType,  # noqa: E402
                               StructField, StructType, TimestampType)

from jobs import common  # noqa: E402
from jobs.provenance import record_run  # noqa: E402
from pulse.config import load_rules  # noqa: E402

EVAL_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("model_version", StringType()),
    StructField("split", StringType()),
    StructField("n_mature", LongType()),
    StructField("n_pending", LongType()),
    StructField("brier", DoubleType()),
    StructField("brier_base_rate", DoubleType()),
    StructField("brier_skill", DoubleType()),
    StructField("mae", DoubleType()),
    StructField("calibration_json", StringType()),
    StructField("evaluated_at", TimestampType()),
    StructField("model_name", StringType()),
])


def latest_labels(labels_df):
    """Her (model_name, entity_id, event_ms) için en son değerlendirilen etiketi alır."""
    w = Window.partitionBy("model_name", "entity_id", "event_ms").orderBy(
        F.col("evaluated_at_ms").desc()
    )
    return (
        labels_df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            "model_name",
            "entity_id",
            "event_ms",
            "label_status",
            "label",
            "evaluated_at_ms",
        )
    )


def compute_metrics(joined_df, model_name: str, split_name: str) -> dict:
    n_pending = joined_df.filter(
        F.col("label_status").isNull() | (F.col("label_status") == "PENDING_LABEL")
    ).count()
    mature = joined_df.filter(
        (F.col("label_status") == "LABELED") & F.col("label").isNotNull()
    )

    if model_name == "forecast_m3_7d":
        agg = mature.agg(
            F.count("*").alias("n"),
            F.avg(F.pow(F.col("prediction") - F.col("label"), 2)).alias("brier"),
            F.avg(F.pow(F.col("baseline") - F.col("label"), 2)).alias("brier_base"),
        ).collect()[0]
        n = int(agg["n"] or 0)
        b = float(agg["brier"]) if n and agg["brier"] is not None else None
        bb = float(agg["brier_base"]) if n and agg["brier_base"] is not None else None
        bss = (1.0 - b / bb) if (n and bb) else None

        bin_expr = F.least(F.lit(9), F.floor(F.col("prediction") * 10.0).cast("int"))
        bins_raw = {
            int(r["k"]): (int(r["c"]), float(r["mf"]), float(r["obs"]))
            for r in mature.withColumn("k", bin_expr)
            .groupBy("k")
            .agg(
                F.count("*").alias("c"),
                F.avg("prediction").alias("mf"),
                F.avg("label").alias("obs"),
            )
            .collect()
        }
        cal = [
            {
                "bin": f"{i / 10:.1f}-{(i + 1) / 10:.1f}",
                "n": bins_raw.get(i, (0, None, None))[0],
                "mean_forecast": bins_raw.get(i, (0, None, None))[1],
                "observed": bins_raw.get(i, (0, None, None))[2],
            }
            for i in range(10)
        ]
        return {
            "split": split_name,
            "n_mature": n,
            "n_pending": n_pending,
            "brier": b,
            "brier_base_rate": bb,
            "brier_skill": bss,
            "mae": None,
            "calibration": cal,
        }

    # Regresyon modelleri (ör. eew_magnitude)
    agg = mature.agg(
        F.count("*").alias("n"),
        F.avg(F.abs(F.col("prediction") - F.col("label"))).alias("mae"),
    ).collect()[0]
    n = int(agg["n"] or 0)
    mae = float(agg["mae"]) if n and agg["mae"] is not None else None
    return {
        "split": split_name,
        "n_mature": n,
        "n_pending": n_pending,
        "brier": None,
        "brier_base_rate": None,
        "brier_skill": None,
        "mae": mae,
        "calibration": [],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--model-name", required=True)
    ap.add_argument("--model-version", default="v1")
    ap.add_argument("--pred-run-id", default=None, help="Opsiyonel: belirli bir tahmin koşusunu filtrele")
    ap.add_argument("--split", default="live-reeval")
    ap.add_argument("--rule-version", default="v1")
    ap.add_argument("--replay-speed", default="bounded-eval")
    ap.add_argument("--replay-offset-ms", type=int, default=None)
    a = ap.parse_args()
    a.mode = "bounded"

    rules = load_rules(a.rule_version)
    spark = common.spark_session(f"eval-ml-{a.run_id}", shuffle_partitions=8)
    spark.sparkContext.setLogLevel("WARN")

    with record_run(spark, a, rules, run_kind="ml-eval") as info:
        info.model_versions = f"{a.model_name}:{a.model_version}"

        preds = spark.read.parquet(f"{common.SEISMIC}/bounded/predictions_pq").filter(
            (F.col("model_name") == a.model_name)
            & (F.col("model_version") == a.model_version)
        )
        if a.pred_run_id:
            preds = preds.filter(F.col("run_id") == a.pred_run_id)

        labels = spark.read.parquet(f"{common.SEISMIC}/bounded/ml_labels_pq").filter(
            F.col("model_name") == a.model_name
        )
        lbl_latest = latest_labels(labels)

        joined = preds.join(
            lbl_latest,
            on=["model_name", "entity_id", "event_ms"],
            how="left",
        ).cache()

        m = compute_metrics(joined, a.model_name, a.split)
        print(
            f"[eval_ml] {a.model_name}:{a.model_version} | split={a.split} "
            f"| n_mature={m['n_mature']} n_pending={m['n_pending']} "
            f"| brier={m['brier']} bss={m['brier_skill']} mae={m['mae']}",
            flush=True,
        )

        now_ts = datetime.now(timezone.utc)
        eval_df = spark.createDataFrame(
            [(
                a.run_id,
                a.model_version,
                m["split"],
                m["n_mature"],
                m["n_pending"],
                m["brier"],
                m["brier_base_rate"],
                m["brier_skill"],
                m["mae"],
                json.dumps(m["calibration"]),
                now_ts,
                a.model_name,
            )],
            schema=EVAL_SCHEMA,
        )

        w = common.TableWriter(spark, a.run_id, "bounded")
        w.write(eval_df, "ml_evaluation_pq", ["model_name"], batch_id=0)
        joined.unpersist()


if __name__ == "__main__":
    main()
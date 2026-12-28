"""UC4 eğitim job'ı (bounded, Spark MLlib): eew_magnitude doğrusal regresyon modeli.

Girdi, eğitim pencerelerinin AYNI UC1 + UC2 job'larından geçmiş bounded çıktısıdır:
  python scripts/training_producer.py
  DRIVER_MEM=5g scripts/submit.sh jobs/uc1_job.py --mode bounded --run-id uc4-train-uc1 \
      --topic seis.training.chunks --triggers-topic seis.triggers.train.v1 --max-offsets 5000000
  scripts/submit.sh jobs/uc2_job.py --mode bounded --run-id uc4-train-uc2 \
      --triggers-topic seis.triggers.train.v1 --max-offsets 5000000
  scripts/submit.sh jobs/train_uc4.py --run-id train-uc4-v1 --uc1-run uc4-train-uc1 --uc2-run uc4-train-uc2

--max-offsets topic'ten büyük olmalı (tek batch): pencereler arasında yıllar var, birden çok batch'te watermark
bir partition'da ileri atlayıp diğerindeki eski pencereleri geç veri diye attırır.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from pyspark.ml.feature import VectorAssembler  # noqa: E402
from pyspark.ml.regression import LinearRegression  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from jobs import common  # noqa: E402
from jobs.provenance import record_run  # noqa: E402
from pulse import ml, uc4  # noqa: E402
from pulse.config import load_rules  # noqa: E402

MODEL_NAME, FEATURE_VERSION = "eew_magnitude", "uc4-f1"
TRAIN_START, TRAIN_END, VAL_END = "2010-01-01T00:00:00Z", "2018-01-01T00:00:00Z", "2019-01-01T00:00:00Z"


def iso_ms(s: str) -> int:
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def read_run(spark, table: str, run_id: str):
    return spark.read.parquet(f"{common.SEISMIC}/bounded/{table}").filter(F.col("run_id") == run_id)


def parse_tiers(s: str) -> list:
    """'HIGH:5.0,SEVERE:6.0' -> [{"tier": "HIGH", "min": 5.0}, ...]"""
    return [{"tier": n, "min": float(v)} for n, v in (x.split(":") for x in s.split(",") if x)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--uc1-run", required=True)
    ap.add_argument("--uc2-run", required=True)
    ap.add_argument("--model-version", default="v1")
    ap.add_argument("--rule-version", default="v1")
    ap.add_argument("--reg-param", type=float, default=0.0)
    ap.add_argument("--alert-tiers", default="", help="v2 alanı alert_tier için kademeler, örn. HIGH:5.0")
    ap.add_argument("--assets", default=os.path.join(common.ROOT, "data"))
    ap.add_argument("--replay-speed", default="bounded-train")
    ap.add_argument("--replay-offset-ms", type=int, default=None)
    a = ap.parse_args()
    local = os.path.join(common.ROOT, "models", MODEL_NAME, f"{a.model_version}.json")
    if os.path.exists(local):
        sys.exit(f"{local} zaten var: modeller üzerine yazılmaz, yeni --model-version ver")
    tiers = parse_tiers(a.alert_tiers)
    rules = load_rules(a.rule_version)
    tr_end, va_end = iso_ms(TRAIN_END), iso_ms(VAL_END)

    spark = common.spark_session(f"train-uc4-{a.run_id}", shuffle_partitions=4)
    spark.sparkContext.setLogLevel("WARN")
    with record_run(spark, a, rules, run_kind="uc4-train") as info:
        info.model_versions, info.feature_version = f"{MODEL_NAME}:{a.model_version}", FEATURE_VERSION
        cands = [r.asDict() for r in read_run(spark, "candidates_pq", a.uc2_run).filter("state = 'PRELIMINARY'")
                 .select("candidate_id", "first_trigger_event_ms", "stations").collect()]
        preds = [r.asDict() for r in read_run(spark, "predictions_pq", a.uc2_run)
                 .filter(F.col("model_name") == MODEL_NAME).select("entity_id", "features").collect()]
        trigs = [r.asDict() for r in read_run(spark, "triggers_pq", a.uc1_run).filter("kind = 'TRIGGER_ON'")
                 .select("seed_id", "trigger_event_ms").collect()]
        with open(os.path.join(a.assets, "training_windows", "index.csv")) as f:
            index = list(csv.DictReader(f))
        rows, excluded = uc4.training_rows(cands, preds, trigs, index)
        for r in rows:
            r["split"] = uc4.split_of(r["origin_ms"], tr_end, va_end)
        assert all(r["split"] for r in rows), "2010-2018 dışında eğitim olayı"
        report = uc4.exclusion_report(rows, excluded)
        print("Eğitim satırları:", json.dumps(report, indent=1), flush=True)

        df = spark.createDataFrame(
            [(r["candidate_id"], r["first_trigger_event_ms"], r["origin_ms"], r["split"], r["magnitude"],
              *[float(r["features"][f]) for f in uc4.FEATURES]) for r in rows],
            "entity_id string, event_ms long, origin_ms long, split string, magnitude double, "
            + ", ".join(f"{f} double" for f in uc4.FEATURES)).cache()
        vec = VectorAssembler(inputCols=uc4.FEATURES, outputCol="fv").transform(df)
        fit = LinearRegression(featuresCol="fv", labelCol="magnitude", regParam=a.reg_param,
                               solver="normal").fit(vec.filter("split = 'train'"))
        train_mags = [r["magnitude"] for r in rows if r["split"] == "train"]
        model = {"model_name": MODEL_NAME, "model_version": a.model_version, "type": "linear",
                 "feature_version": FEATURE_VERSION, "features": uc4.FEATURES,
                 "coefficients": {"intercept": float(fit.intercept),
                                  **dict(zip(uc4.FEATURES, map(float, fit.coefficients)))},
                 "alert_threshold": 4.0, "baseline": sum(train_mags) / len(train_mags)}
        if tiers:
            model["alert_tiers"] = tiers

        # Değerlendirme canlıdaki skorlama fonksiyonuyla; Spark'ın tahminiyle aynı olduğu da doğrulanır
        spark_pred = {r["entity_id"]: r["prediction"] for r in fit.transform(vec).select("entity_id", "prediction").collect()}
        pairs = {"train": [], "val": []}
        for r in rows:
            p = ml.score(model, r["features"])
            assert abs(p - spark_pred[r["candidate_id"]]) < 1e-6, "pulse.ml.score ile Spark uyuşmuyor"
            pairs[r["split"]].append((p, r["magnitude"]))
        metrics = {s: uc4.magnitude_metrics(x, model["baseline"], model["alert_threshold"]) for s, x in pairs.items()}
        print("Metrikler:", json.dumps(metrics, indent=1), flush=True)
        model.update(train_window=[TRAIN_START, TRAIN_END], val_window=[TRAIN_END, VAL_END], reg_param=a.reg_param,
                     run_id=a.run_id, source_runs=[a.uc1_run, a.uc2_run], metrics=metrics, training_rows=report)

        # Ortak ML tabloları. Büyüklük etiketi ml_labels_pq'da (label DOUBLE); ml_training_sets_pq.label INT, boş kalır
        now = datetime.now(timezone.utc)
        w = common.TableWriter(spark, a.run_id, "bounded")
        name = F.lit(MODEL_NAME).alias("model_name")
        w.write(df.select(F.lit(a.run_id).alias("run_id"), "entity_id", "event_ms",
                          F.timestamp_millis("event_ms").alias("event_ts"),
                          F.create_map(*[x for f in uc4.FEATURES for x in (F.lit(f), F.col(f))]).alias("features"),
                          F.lit(None).cast("double").alias("base_rate"), F.lit("LABELED").alias("label_status"),
                          F.lit(None).cast("int").alias("label"), F.lit(False).alias("is_warmup"), name, "split"),
                "ml_training_sets_pq", ["model_name", "split"], 0)
        # katalog revizyonları en geç 7 gün içinde biter; etiket o anda kesindir
        w.write(df.select(F.lit(a.run_id).alias("run_id"), "entity_id", "event_ms",
                          (F.col("origin_ms") + 7 * 86_400_000).alias("label_cutoff_ms"),
                          F.lit("LABELED").alias("label_status"), F.col("magnitude").alias("label"),
                          F.lit(int(now.timestamp() * 1000)).cast("long").alias("evaluated_at_ms"), name,
                          common.dt_col("event_ms").alias("dt")).coalesce(1),
                "ml_labels_pq", ["model_name", "dt"], 0)
        w.write(spark.createDataFrame(
            [(a.run_id, a.model_version, s, m["n"], 0, None, None, None, m["mae"], json.dumps(m), now, MODEL_NAME)
             for s, m in metrics.items()],
            "run_id string, model_version string, split string, n_mature long, n_pending long, brier double, "
            "brier_base_rate double, brier_skill double, mae double, calibration_json string, "
            "evaluated_at timestamp, model_name string"), "ml_evaluation_pq", ["model_name"], 0)

        os.makedirs(os.path.dirname(local), exist_ok=True)
        with open(local, "w") as f:
            json.dump(model, f, indent=2, ensure_ascii=False)
            f.write("\n")
        hdfs = f"{common.SEISMIC}/models/{MODEL_NAME}/{a.model_version}.json"
        w.fs.mkdirs(w.Path(hdfs).getParent())
        w.fs.copyFromLocalFile(False, True, w.Path(f"file://{local}"), w.Path(hdfs))
        w.write(spark.createDataFrame(
            [(a.run_id, a.model_version, "linear", FEATURE_VERSION, hdfs, f"{TRAIN_START}..{TRAIN_END}",
              f"{TRAIN_END}..{VAL_END}", json.dumps(metrics), now, MODEL_NAME)],
            "run_id string, model_version string, model_type string, feature_version string, hdfs_path string, "
            "train_window string, val_window string, metrics_json string, created_at timestamp, model_name string"),
            "model_registry_pq", ["model_name"], 0)
        print(f"Model yazıldı: {local} ve {hdfs}", flush=True)


if __name__ == "__main__":
    main()

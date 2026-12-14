"""UC3 eğitim job'ı (bounded, Spark MLlib): forecast_m3_7d lojistik regresyon modeli.

Çalıştırma:
  scripts/submit.sh jobs/train_uc3.py --run-id train-uc3-v1 --model-version v1
"""
from __future__ import annotations

import argparse
import bisect
import csv
import json
import os
import shutil
import sys
import tempfile
from datetime import datetime, timezone
from typing import Dict, List

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from pyspark.ml.classification import LogisticRegression  # noqa: E402
from pyspark.ml.feature import VectorAssembler  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (DoubleType, LongType, StringType,  # noqa: E402
                               StructField, StructType, TimestampType)

from jobs import common  # noqa: E402
from jobs.provenance import record_run  # noqa: E402
from pulse import ml, uc3  # noqa: E402
from pulse.config import load_rules  # noqa: E402

TRAIN_WARMUP_END = "2000-02-01T00:00:00Z"
TRAIN_END = "2018-01-01T00:00:00Z"
VAL_END = "2019-01-01T00:00:00Z"
TEST_END = "2020-01-01T00:00:00Z"
FEED_END = "2020-01-15T00:00:00Z"

REG_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("model_version", StringType()),
    StructField("model_type", StringType()),
    StructField("feature_version", StringType()),
    StructField("hdfs_path", StringType()),
    StructField("train_window", StringType()),
    StructField("val_window", StringType()),
    StructField("metrics_json", StringType()),
    StructField("created_at", TimestampType()),
    StructField("model_name", StringType()),
])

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


def _final_m3_by_cell(catalog_csv: str, target_mag: float) -> Dict[str, List[int]]:
    latest = {}
    with open(catalog_csv) as f:
        for r in csv.DictReader(f):
            if r.get("is_slot_tick") == "true":
                continue
            eid = r["event_id"]
            ver = int(r["version"])
            if eid not in latest or ver >= latest[eid][0]:
                latest[eid] = (ver, uc3.iso_ms(r["origin_time"]), float(r["lat"]),
                               float(r["lon"]), float(r["magnitude"]))
    by_cell: Dict[str, List[int]] = {}
    for _v, oms, lat, lon, mag in latest.values():
        if mag >= target_mag:
            c = uc3.cell_id(lat, lon)
            if c:
                by_cell.setdefault(c, []).append(oms)
    for xs in by_cell.values():
        xs.sort()
    return by_cell


def _has_m3_in_horizon(origins: List[int], slot_ms: int, end_ms: int) -> int:
    idx = bisect.bisect_right(origins, slot_ms)
    return 1 if idx < len(origins) and origins[idx] <= end_ms else 0


def build_point_in_time_dataset(catalog_csv: str, fault_km: Dict[str, float],
                                cell_stats: Dict[str, dict], rules: dict,
                                out_dir: str) -> Dict[str, int]:
    r = dict(uc3.DEFAULT_UC3_RULES)
    r.update(rules.get("uc3", {}))
    horizon_ms = int(r["horizon_days"]) * uc3.DAY
    cutoff_ms = int(r["label_cutoff_days"]) * uc3.DAY
    feed_end_ms = uc3.iso_ms(FEED_END)
    wu_end = uc3.iso_ms(TRAIN_WARMUP_END)
    tr_end = uc3.iso_ms(TRAIN_END)
    va_end = uc3.iso_ms(VAL_END)
    te_end = uc3.iso_ms(TEST_END)

    m3_by_cell = _final_m3_by_cell(catalog_csv, float(r["target_mag"]))
    tracker = uc3.RegionTracker(fault_km, rules=rules, model=None,
                                cell_stats=cell_stats, warmup_end_ms=wu_end)

    schema = pa.schema([
        ("entity_id", pa.string()),
        ("event_ms", pa.int64()),
        ("split", pa.string()),
        ("is_warmup", pa.bool_()),
        ("n_1d", pa.float64()),
        ("n_7d", pa.float64()),
        ("n_30d", pa.float64()),
        ("n_m3_30d", pa.float64()),
        ("max_mag_7d", pa.float64()),
        ("hours_since_m3", pa.float64()),
        ("rate_ratio_7d", pa.float64()),
        ("fault_km", pa.float64()),
        ("base_rate", pa.float64()),
        ("label_status", pa.string()),
        ("label", pa.int32()),
    ])

    os.makedirs(out_dir, exist_ok=True)
    buf = {name: [] for name in schema.names}
    part_idx = 0
    counts = {"warmup": 0, "train": 0, "val": 0, "test": 0, "pending": 0}

    def flush():
        nonlocal part_idx
        if not buf["entity_id"]:
            return
        tbl = pa.table(buf, schema=schema)
        pq.write_table(tbl, os.path.join(out_dir, f"part-{part_idx:05d}.parquet"), compression="snappy")
        part_idx += 1
        for k in buf:
            buf[k].clear()

    def split_of(slot_ms: int) -> str:
        if slot_ms < wu_end:
            return "warmup"
        if slot_ms < tr_end:
            return "train"
        if slot_ms < va_end:
            return "val"
        if slot_ms < te_end:
            return "test"
        return "post"

    def emit_records(records):
        for rec in records:
            if rec["type"] != "profile":
                continue
            sm = rec["slot_ms"]
            sp = split_of(sm)
            if sp == "post":
                continue
            c = rec["region_cell"]
            if sm + cutoff_ms <= feed_end_ms:
                lstatus = "LABELED"
                lbl = _has_m3_in_horizon(m3_by_cell.get(c, []), sm, sm + horizon_ms)
            else:
                lstatus = "PENDING_LABEL"
                lbl = None
                counts["pending"] += 1
            counts[sp] += 1
            buf["entity_id"].append(c)
            buf["event_ms"].append(sm)
            buf["split"].append(sp)
            buf["is_warmup"].append(bool(rec["is_warmup"]))
            for fn in uc3.FEATURE_NAMES:
                buf[fn].append(float(rec[fn]))
            buf["base_rate"].append(float(cell_stats[c]["base_rate_7d"]))
            buf["label_status"].append(lstatus)
            buf["label"].append(lbl)
        flush()

    slots_since_step = 0
    total_slots = 0
    with open(catalog_csv) as f:
        for row in csv.DictReader(f):
            t = uc3.iso_ms(row["available_at"])
            if row["is_slot_tick"] == "true":
                tracker.on_message({"type": "slot_tick", "slot_ms": t})
                slots_since_step += 1
                total_slots += 1
                if slots_since_step >= 120:
                    slots_since_step = 0
                    emit_records(tracker.step())
                    if total_slots % 6000 == 0:
                        print(f"    ... {total_slots} slot işlendi", flush=True)
            else:
                tracker.on_message({
                    "type": "publication",
                    "event_id": row["event_id"],
                    "version": int(row["version"]),
                    "available_at_ms": t,
                    "origin_ms": uc3.iso_ms(row["origin_time"]),
                    "lat": float(row["lat"]),
                    "lon": float(row["lon"]),
                    "magnitude": float(row["magnitude"]),
                })

    emit_records(tracker.step())
    return counts


def evaluate_split(scored_df, split_name: str) -> dict:
    sub = scored_df.filter(F.col("split") == split_name)
    n_pending = sub.filter(F.col("label_status") == "PENDING_LABEL").count()
    mature = sub.filter(F.col("label_status") == "LABELED")
    agg = mature.agg(
        F.count("*").alias("n"),
        F.avg(F.pow(F.col("prob") - F.col("label"), 2)).alias("brier"),
        F.avg(F.pow(F.col("base_rate") - F.col("label"), 2)).alias("brier_base"),
    ).collect()[0]
    n = int(agg["n"] or 0)
    b = float(agg["brier"]) if n else None
    bb = float(agg["brier_base"]) if n else None
    bss = (1.0 - b / bb) if (n and bb) else None

    bin_expr = F.least(F.lit(9), F.floor(F.col("prob") * 10.0).cast("int"))
    bins_raw = {
        int(r["k"]): (int(r["c"]), float(r["mf"]), float(r["obs"]))
        for r in mature.withColumn("k", bin_expr).groupBy("k").agg(
            F.count("*").alias("c"), F.avg("prob").alias("mf"), F.avg("label").alias("obs")
        ).collect()
    }
    cal = []
    for i in range(10):
        c, mf, obs = bins_raw.get(i, (0, None, None))
        cal.append({"bin": f"{i / 10:.1f}-{(i + 1) / 10:.1f}", "n": c, "mean_forecast": mf, "observed": obs})
    return {"split": split_name, "n_mature": n, "n_pending": n_pending,
            "brier": b, "brier_base_rate": bb, "brier_skill": bss, "calibration": cal}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--model-version", default="v1")
    ap.add_argument("--rule-version", default="v1")
    ap.add_argument("--reg-param", type=float, default=0.01)
    ap.add_argument("--max-iter", type=int, default=100)
    ap.add_argument("--assets", default=os.path.join(common.ROOT, "data"))
    ap.add_argument("--replay-speed", default="bounded-train")
    ap.add_argument("--replay-offset-ms", type=int, default=None)
    a = ap.parse_args()
    a.mode = "bounded"

    rules = load_rules(a.rule_version)
    catalog_csv = os.path.join(a.assets, "catalog_feed.csv")
    fault_km = uc3.load_fault_km(a.assets)
    cell_stats = uc3.compute_cell_stats(catalog_csv, "2000-01-01T00:00:00Z", TRAIN_END,
                                        min_mag=rules["uc3"]["min_mag"],
                                        target_mag=rules["uc3"]["target_mag"])

    tmp_dir = tempfile.mkdtemp(prefix="uc3_train_")
    try:
        print("1/4 Point-in-time özellik ve etiket seti üretiliyor (RegionTracker)...", flush=True)
        counts = build_point_in_time_dataset(catalog_csv, fault_km, cell_stats, rules, tmp_dir)
        print(f"    Satır sayıları: {counts}", flush=True)

        spark = common.spark_session(f"train-uc3-{a.run_id}", shuffle_partitions=8)
        spark.sparkContext.setLogLevel("WARN")

        with record_run(spark, a, rules, run_kind="uc3-train") as info:
            info.model_versions = f"forecast_m3_7d:{a.model_version}"
            info.feature_version = "v1"

            raw = spark.read.parquet(f"file://{tmp_dir}").cache()

            feat_map = F.create_map(*[x for fn in uc3.FEATURE_NAMES for x in (F.lit(fn), F.col(fn))])
            ts_df = raw.select(
                F.lit(a.run_id).alias("run_id"),
                "entity_id", "event_ms",
                F.timestamp_millis("event_ms").alias("event_ts"),
                feat_map.alias("features"),
                "base_rate", "label_status", "label", "is_warmup",
                F.lit("forecast_m3_7d").alias("model_name"),
                "split",
            )
            w = common.TableWriter(spark, a.run_id, "bounded")
            w.write(ts_df, "ml_training_sets_pq", ["model_name", "split"], batch_id=0)

            print("2/4 Spark MLlib LogisticRegression eğitiliyor (2000-2017)...", flush=True)
            assembler = VectorAssembler(inputCols=uc3.FEATURE_NAMES, outputCol="features_vec")
            vec_df = assembler.transform(raw)
            train_df = vec_df.filter((F.col("split") == "train") & (F.col("label_status") == "LABELED"))

            lr = LogisticRegression(
                featuresCol="features_vec", labelCol="label",
                maxIter=a.max_iter, regParam=a.reg_param, elasticNetParam=0.0,
                standardization=True,
            )
            lr_model = lr.fit(train_df)

            coeffs = {"intercept": float(lr_model.intercept)}
            for fn, val in zip(uc3.FEATURE_NAMES, lr_model.coefficients.toArray().tolist()):
                coeffs[fn] = float(val)

            scored = lr_model.transform(vec_df).withColumn(
                "prob", vector_to_array("probability")[1]
            ).cache()

            sample_row = scored.filter("split = 'val'").limit(1).collect()[0]
            tmp_model = {
                "model_name": "forecast_m3_7d",
                "model_version": a.model_version,
                "type": "logistic",
                "feature_version": "v1",
                "features": uc3.FEATURE_NAMES,
                "coefficients": coeffs,
            }
            p_py = ml.score(tmp_model, {fn: sample_row[fn] for fn in uc3.FEATURE_NAMES})
            assert abs(p_py - sample_row["prob"]) < 1e-6, f"Skor uyuşmazlığı: py={p_py}, spark={sample_row['prob']}"

            print("3/4 Değerlendirme (train / val 2018 / test 2019, yalnızca olgun etiketler)...", flush=True)
            m_train = evaluate_split(scored, "train")
            m_val = evaluate_split(scored, "val")
            m_test = evaluate_split(scored, "test")
            for m in (m_train, m_val, m_test):
                print(f"    {m['split']:5s} | n={m['n_mature']:7d} (pending={m['n_pending']}) "
                      f"| brier={m['brier']:.6f} | base={m['brier_base_rate']:.6f} | BSS={m['brier_skill']:.4f}",
                      flush=True)

            model_json = {
                **tmp_model,
                "train_window": [TRAIN_WARMUP_END, TRAIN_END],
                "val_window": [TRAIN_END, VAL_END],
                "test_window": [VAL_END, TEST_END],
                "reg_param": a.reg_param,
                "run_id": a.run_id,
                "metrics": {
                    "train": {k: m_train[k] for k in ("n_mature", "brier", "brier_base_rate", "brier_skill")},
                    "val_2018": {k: m_val[k] for k in ("n_mature", "brier", "brier_base_rate", "brier_skill")},
                    "test_2019": {k: m_test[k] for k in ("n_mature", "brier", "brier_base_rate", "brier_skill")},
                },
                "cell_stats": cell_stats,
            }

            local_dir = os.path.join(common.ROOT, "models", "forecast_m3_7d")
            os.makedirs(local_dir, exist_ok=True)
            local_path = os.path.join(local_dir, f"{a.model_version}.json")
            with open(local_path, "w") as f:
                json.dump(model_json, f, indent=2)

            hdfs_model = f"{common.SEISMIC}/models/forecast_m3_7d/{a.model_version}.json"
            jvm = spark._jvm
            Path = jvm.org.apache.hadoop.fs.Path
            fs = Path(common.SEISMIC).getFileSystem(spark._jsc.hadoopConfiguration())
            fs.mkdirs(Path(hdfs_model).getParent())
            fs.copyFromLocalFile(False, True, Path(local_path), Path(hdfs_model))

            now_ts = datetime.now(timezone.utc)
            reg_df = spark.createDataFrame([(
                a.run_id, a.model_version, "logistic", "v1", hdfs_model,
                f"{TRAIN_WARMUP_END}..{TRAIN_END}", f"{TRAIN_END}..{VAL_END}",
                json.dumps(model_json["metrics"]), now_ts, "forecast_m3_7d",
            )], schema=REG_SCHEMA)
            w.write(reg_df, "model_registry_pq", ["model_name"], batch_id=0)

            eval_rows = [(
                a.run_id, a.model_version, m["split"], m["n_mature"], m["n_pending"],
                m["brier"], m["brier_base_rate"], m["brier_skill"], None,
                json.dumps(m["calibration"]), now_ts, "forecast_m3_7d",
            ) for m in (m_train, m_val, m_test)]
            eval_df = spark.createDataFrame(eval_rows, schema=EVAL_SCHEMA)
            w.write(eval_df, "ml_evaluation_pq", ["model_name"], batch_id=0)

            print(f"4/4 Model yazıldı: {local_path} ve {hdfs_model}", flush=True)
            scored.unpersist()
            raw.unpersist()
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    main()

"""Ortak ML platformu: gecikmeli etiket üretimi, revizyon güncelleme ve yeniden değerlendirme.

--as-of verilince data/catalog_feed.csv dosyasını o ana kadar ulaşmış katalog yayın ve
revizyonlarıyla (available_at <= as_of) okuyarak ml_labels_pq tablosuna yeni değerlendirme
anlık görüntüsü (evaluated_at_ms = as_of_ms) yazar; ardından predictions_pq ile ml_labels_pq
tablolarını (model_name, entity_id, event_ms) üzerinden en güncel etiketle birleştirip
ml_evaluation_pq tablosuna güncel metrikleri yazar.

Örnek çalıştırma:
  scripts/submit.sh jobs/eval_ml.py --run-id eval-uc3-t1 --model-name forecast_m3_7d \
    --pred-run-id uc3-bounded-v1 --as-of 2019-07-25T00:00:00Z --split live-asof-2019-07-25
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional, Tuple

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from pyspark.sql import Window, functions as F  # noqa: E402
from pyspark.sql.types import (DoubleType, LongType, StringType,  # noqa: E402
                               StructField, StructType, TimestampType)

from jobs import common  # noqa: E402
from jobs.provenance import record_run  # noqa: E402
from pulse.config import load_rules  # noqa: E402
from pulse.uc3 import DAY, cell_id, delayed_label, iso_ms  # noqa: E402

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

LABEL_RAW_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("entity_id", StringType()),
    StructField("event_ms", LongType()),
    StructField("label_cutoff_ms", LongType()),
    StructField("label_status", StringType()),
    StructField("label", DoubleType()),
    StructField("evaluated_at_ms", LongType()),
    StructField("model_name", StringType()),
])


def catalog_as_of(catalog_csv: str, as_of_ms: int,
                  min_origin_dt: Optional[str] = None) -> Dict[str, dict]:
    """catalog_feed.csv dosyasından as_of_ms anına kadar yayımlanmış en güncel sürümleri döndürür."""
    events: Dict[str, dict] = {}
    with open(catalog_csv, newline="") as fh:
        for r in csv.DictReader(fh):
            if r.get("is_slot_tick", "").lower() == "true" or not r.get("event_id"):
                continue
            ot = r.get("origin_time", "")
            if min_origin_dt and ot[:10] < min_origin_dt:
                continue
            av_ms = iso_ms(r["available_at"])
            if av_ms > as_of_ms:
                continue
            eid = r["event_id"]
            ver = int(r["version"])
            prev = events.get(eid)
            if prev is None or ver >= prev["version"]:
                events[eid] = {
                    "event_id": eid,
                    "version": ver,
                    "origin_ms": iso_ms(ot),
                    "lat": float(r["lat"]),
                    "lon": float(r["lon"]),
                    "magnitude": float(r["magnitude"]),
                    "available_ms": av_ms,
                }
    return events


def build_forecast_labels(pred_keys: Iterable[Tuple[str, int]], catalog_events: Dict[str, dict],
                          as_of_ms: int, horizon_days: int = 7, cutoff_days: int = 14,
                          target_mag: float = 3.0) -> List[Tuple]:
    """UC3 (forecast_m3_7d) için pulse.uc3.delayed_label ile gecikmeli etiket üretir."""
    m3_by_cell: Dict[str, List[int]] = {}
    for ev in catalog_events.values():
        if ev["magnitude"] >= target_mag:
            c = cell_id(ev["lat"], ev["lon"])
            if c:
                m3_by_cell.setdefault(c, []).append(ev["origin_ms"])

    out = []
    for cell, slot_ms in pred_keys:
        slot_ms = int(slot_ms)
        status, lbl = delayed_label(
            cell, slot_ms, m3_by_cell, as_of_ms,
            horizon_days=horizon_days, cutoff_days=cutoff_days,
        )
        out.append((
            cell,
            slot_ms,
            slot_ms + cutoff_days * DAY,
            status,
            float(lbl) if lbl is not None else None,
            int(as_of_ms),
        ))
    return out


def build_eew_labels(pred_keys: Iterable[Tuple[str, int]], cand_to_event: Dict[str, str],
                     catalog_events: Dict[str, dict], as_of_ms: int,
                     cutoff_days: int = 7) -> List[Tuple]:
    """UC4 (eew_magnitude) için aday -> katalog eşleşmesi üzerinden gecikmeli/revize etiket üretir."""
    out = []
    for cid, event_ms in pred_keys:
        event_ms = int(event_ms)
        eid = cand_to_event.get(cid)
        ev = catalog_events.get(eid) if eid else None
        if ev is not None:
            out.append((
                cid,
                event_ms,
                int(ev["origin_ms"]) + cutoff_days * DAY,
                "LABELED",
                float(ev["magnitude"]),
                int(as_of_ms),
            ))
        elif eid is not None or as_of_ms < event_ms + cutoff_days * DAY:
            out.append((
                cid,
                event_ms,
                event_ms + cutoff_days * DAY,
                "PENDING_LABEL",
                None,
                int(as_of_ms),
            ))
        else:
            out.append((
                cid,
                event_ms,
                event_ms + cutoff_days * DAY,
                "UNMATCHED",
                None,
                int(as_of_ms),
            ))
    return out


def latest_labels(labels_df, as_of_ms: Optional[int] = None):
    """Her (model_name, entity_id, event_ms) için en son değerlendirilen etiketi alır.
    as_of_ms verilirse o andan sonra üretilmiş etiketler görülmez (geçmiş tarihli değerlendirme geleceği bilmesin)."""
    if as_of_ms is not None:
        labels_df = labels_df.filter(F.col("evaluated_at_ms") <= as_of_ms)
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


def _load_cand_to_event(spark, pred_run_id: Optional[str]) -> Dict[str, str]:
    cands = spark.read.parquet(f"{common.SEISMIC}/bounded/candidates_pq")
    if pred_run_id:
        cands = cands.filter(F.col("run_id") == pred_run_id)
    return final_matches(cands)


def final_matches(cands) -> Dict[str, str]:
    """candidate_id -> son durumdaki event_id. Boş eşleşmeler son durum seçildikten SONRA elenir:
    önce elenirse geri çekilmiş bir eşleşmenin eski olayı geri gelir."""
    w = Window.partitionBy("candidate_id").orderBy(
        F.col("event_ms").desc(),
        (F.col("state") == "REVISED").desc(),  # aynı andaki MATCHED'den sonradır
        F.col("catalog_version").desc(),
        F.col("emitted_wall_ms").desc(),
    )
    rows = (
        cands.withColumn("_rn", F.row_number().over(w))
        .filter((F.col("_rn") == 1) & F.col("catalog_event_id").isNotNull())
        .select("candidate_id", "catalog_event_id")
        .collect()
    )
    return {r["candidate_id"]: r["catalog_event_id"] for r in rows}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--model-name", required=True)
    ap.add_argument("--model-version", default="v1")
    ap.add_argument("--pred-run-id", default=None, help="Opsiyonel: belirli bir tahmin koşusunu filtrele")
    ap.add_argument("--as-of", default=None, help="ISO zaman kesiti: catalog_feed.csv ile ml_labels_pq yenile")
    ap.add_argument("--catalog-csv", default=os.path.join(common.ROOT, "data", "catalog_feed.csv"))
    ap.add_argument("--include-warmup", action="store_true")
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
        if not a.include_warmup and "is_warmup" in preds.columns:
            preds = preds.filter(F.col("is_warmup").isNull() | (~F.col("is_warmup")))
        preds = preds.cache()

        w = common.TableWriter(spark, a.run_id, "bounded")
        labels_path = f"{common.SEISMIC}/bounded/ml_labels_pq"

        if a.as_of:
            as_of_ms = iso_ms(a.as_of)
            pred_keys = [
                (r["entity_id"], int(r["event_ms"]))
                for r in preds.select("entity_id", "event_ms").distinct().collect()
            ]
            min_ms = min((ms for _, ms in pred_keys), default=as_of_ms) - 2 * DAY
            min_dt = datetime.fromtimestamp(min_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
            cat_events = catalog_as_of(a.catalog_csv, as_of_ms, min_origin_dt=min_dt)

            if a.model_name == "forecast_m3_7d":
                uc3_r = rules.get("uc3", {})
                raw_lbls = build_forecast_labels(
                    pred_keys, cat_events, as_of_ms,
                    horizon_days=int(uc3_r.get("horizon_days", 7)),
                    cutoff_days=int(uc3_r.get("label_cutoff_days", 14)),
                    target_mag=float(uc3_r.get("target_mag", 3.0)),
                )
            else:
                cand_map = _load_cand_to_event(spark, a.pred_run_id)
                raw_lbls = build_eew_labels(pred_keys, cand_map, cat_events, as_of_ms)

            new_rows = [
                (a.run_id, eid, ems, cut, st, lbl, ev_ms, a.model_name)
                for eid, ems, cut, st, lbl, ev_ms in raw_lbls
            ]
            new_df = spark.createDataFrame(new_rows, schema=LABEL_RAW_SCHEMA).withColumn(
                "dt", common.dt_col("event_ms")
            ).cache()

            newly_labeled, revised = 0, 0
            try:
                prev_raw = spark.read.parquet(labels_path).filter(F.col("model_name") == a.model_name)
                prev_latest = latest_labels(prev_raw, as_of_ms).select(
                    "entity_id", "event_ms",
                    F.col("label_status").alias("prev_status"),
                    F.col("label").alias("prev_label"),
                )
                diff = new_df.join(prev_latest, on=["entity_id", "event_ms"], how="left")
                stats = diff.agg(
                    F.sum(F.when(
                        (F.col("label_status") == "LABELED")
                        & (F.col("prev_status").isNull() | (F.col("prev_status") != "LABELED")),
                        1,
                    ).otherwise(0)).alias("newly"),
                    F.sum(F.when(
                        (F.col("label_status") == "LABELED")
                        & (F.col("prev_status") == "LABELED")
                        & F.col("label").isNotNull()
                        & F.col("prev_label").isNotNull()
                        & (F.abs(F.col("label") - F.col("prev_label")) > 1e-9),
                        1,
                    ).otherwise(0)).alias("rev"),
                ).collect()[0]
                newly_labeled = int(stats["newly"] or 0)
                revised = int(stats["rev"] or 0)
            except Exception:
                newly_labeled = new_df.filter(F.col("label_status") == "LABELED").count()

            w.write(new_df.coalesce(1), "ml_labels_pq", ["model_name", "dt"], batch_id=0)
            print(
                f"[eval_ml] label_refresh as_of={a.as_of} | written={len(new_rows)} "
                f"| newly_labeled={newly_labeled} | revised={revised}",
                flush=True,
            )
            new_df.unpersist()

        labels = spark.read.parquet(labels_path).filter(F.col("model_name") == a.model_name)
        lbl_latest = latest_labels(labels, iso_ms(a.as_of) if a.as_of else None)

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

        w.write(eval_df, "ml_evaluation_pq", ["model_name"], batch_id=0)
        joined.unpersist()
        preds.unpersist()


if __name__ == "__main__":
    main()

"""UC3 Spark job: seis.catalog.feed -> region_profiles, predictions (forecast_m3_7d).

Live    : spark-submit jobs/uc3_job.py --mode live    --run-id live-uc3-001
Bounded : spark-submit jobs/uc3_job.py --mode bounded --run-id bnd-uc3-001

İş mantığı pulse/uc3.py (tests/test_uc3.py). Tek anahtarlı keyed state ('grid'): 140 hücrenin
tamamında event_id -> son sürüm tutulur; saat katalog mesajlarının kendisinden ilerlediği için
çıktı micro-batch sınırlarından bağımsızdır (live == bounded).
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import zlib
from typing import Iterator, Optional

import pandas as pd

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle  # noqa: E402
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType,  # noqa: E402
                               MapType, StringType, StructField, StructType)

from jobs import common  # noqa: E402
from jobs.provenance import record_run  # noqa: E402
from pulse import uc3  # noqa: E402
from pulse.config import load_rules  # noqa: E402
from pulse.ml import load_model  # noqa: E402

OUT_COLS = [
    ("rtype", StringType()),
    ("region_cell", StringType()),
    ("event_ms", LongType()),
    ("n_1d", IntegerType()),
    ("n_7d", IntegerType()),
    ("n_30d", IntegerType()),
    ("n_m3_30d", IntegerType()),
    ("max_mag_7d", DoubleType()),
    ("hours_since_m3", DoubleType()),
    ("rate_ratio_7d", DoubleType()),
    ("fault_km", DoubleType()),
    ("features", MapType(StringType(), DoubleType())),
    ("prediction", DoubleType()),
    ("baseline", DoubleType()),
    ("is_warmup", BooleanType()),
    ("stats_json", StringType()),
    ("emitted_wall_ms", LongType()),
]
OUT_SCHEMA = StructType([StructField(n, t) for n, t in OUT_COLS])
STATE_CHUNK_SCHEMA = StructType([
    StructField("idx", IntegerType()),
    StructField("chunk", StringType()),
])
CHUNK_SIZE = 16384  # 16 KB: Spark 4.0 state server büyük tekil ValueState pickle hatasını önler


class UC3Processor(StatefulProcessor):
    def __init__(self, rules: dict, model: Optional[dict], fault_km: dict, warmup_end_ms: int):
        self.rules = rules
        self.model = model
        self.fault_km = fault_km
        self.warmup_end_ms = warmup_end_ms

    def init(self, handle: StatefulProcessorHandle) -> None:
        from pulse.uc3 import RegionTracker
        self.RegionTracker = RegionTracker
        self.state = handle.getListState("grid_chunks", STATE_CHUNK_SCHEMA)

    def _load_state(self) -> Optional[dict]:
        if not self.state.exists():
            return None
        parts = sorted(self.state.get(), key=lambda x: x[0])
        if not parts:
            return None
        raw = base64.b64decode("".join(p[1] for p in parts))
        return json.loads(zlib.decompress(raw).decode("utf-8"))

    def _save_state(self, state_dict: dict) -> None:
        raw = json.dumps(state_dict, separators=(",", ":")).encode("utf-8")
        b64 = base64.b64encode(zlib.compress(raw, level=1)).decode("ascii")
        self.state.clear()
        for idx, pos in enumerate(range(0, len(b64), CHUNK_SIZE)):
            self.state.appendValue((idx, b64[pos:pos + CHUNK_SIZE]))

    def handleInputRows(self, key, rows: Iterator[pd.DataFrame], timerValues) -> Iterator[pd.DataFrame]:
        tr = self.RegionTracker(
            self.fault_km, rules=self.rules, model=self.model,
            warmup_end_ms=self.warmup_end_ms,
            state=self._load_state(),
        )
        batch = pd.concat(list(rows), ignore_index=True).sort_values(["kpart", "koff"])
        for val in batch["value"]:
            tr.on_message(json.loads(val))
        out = tr.step()
        self._save_state(tr.to_state())

        wall = common.now_ms()
        recs = [{
            **{k: None for k, _ in OUT_COLS},
            "rtype": "stats",
            "stats_json": json.dumps(dict(tr.stats, wm=tr.wm, events=len(tr.events), m3_events=len(tr.m3_events))),
            "emitted_wall_ms": wall,
        }]
        for o in out:
            r = {k: None for k, _ in OUT_COLS}
            r["rtype"] = o["type"]
            r["emitted_wall_ms"] = wall
            r["is_warmup"] = bool(o["is_warmup"])
            if o["type"] == "profile":
                r["region_cell"] = o["region_cell"]
                r["event_ms"] = int(o["slot_ms"])
                r["n_1d"] = int(o["n_1d"])
                r["n_7d"] = int(o["n_7d"])
                r["n_30d"] = int(o["n_30d"])
                r["n_m3_30d"] = int(o["n_m3_30d"])
                r["max_mag_7d"] = float(o["max_mag_7d"])
                r["hours_since_m3"] = float(o["hours_since_m3"])
                r["rate_ratio_7d"] = float(o["rate_ratio_7d"])
                r["fault_km"] = float(o["fault_km"])
            elif o["type"] == "prediction":
                r["region_cell"] = o["entity_id"]
                r["event_ms"] = int(o["event_ms"])
                r["features"] = o["features"]
                r["prediction"] = float(o["prediction"])
                r["baseline"] = float(o["baseline"])
            recs.append(r)
        yield pd.DataFrame(recs, columns=[n for n, _ in OUT_COLS], dtype=object)

    def close(self) -> None:
        pass


def build(spark, a, rules, model, fault_km, warmup_end_ms):
    start_ms = uc3.iso_ms(a.catalog_start) if a.catalog_start else None
    cat = (common.kafka_stream(spark, a.catalog_topic, a.mode, start_ms=start_ms, max_offsets=a.max_offsets)
           .select(F.col("partition").alias("kpart"), F.col("offset").alias("koff"),
                   F.col("value").cast("string").alias("value"), F.col("timestamp")))
    # UC3 yalnızca publication ve slot_tick kullanır; heartbeat'leri erken atmak sonucu değiştirmez (~10x hız)
    cat = cat.filter(F.get_json_object("value", "$.type") != "heartbeat")
    if a.end:
        end_ts = F.timestamp_millis(F.lit(uc3.iso_ms(a.end)))
        cat = cat.filter(F.col("timestamp") < end_ts)
    cat = cat.drop("timestamp").withColumn("k", F.lit("grid"))
    return cat.groupBy("k").transformWithStateInPandas(
        statefulProcessor=UC3Processor(rules, model, fault_km, warmup_end_ms),
        outputStructType=OUT_SCHEMA, outputMode="Append", timeMode="None",
    )


def sink(a, rules, model, spark):
    w = common.TableWriter(spark, a.run_id, a.mode)
    rv = rules["rule_version"]
    sfx = "avro" if a.mode == "live" else "pq"

    def each_batch(df, batch_id):
        df = df.withColumn("run_id", F.lit(a.run_id)).persist()

        stats = (df.filter("rtype = 'stats'")
                 .select("run_id", "stats_json", "emitted_wall_ms")
                 .withColumn("batch_id", F.lit(batch_id))
                 .withColumn("dt", common.dt_col("emitted_wall_ms")))
        w.write(stats, f"uc3_stats_{sfx}", ["dt"], batch_id)

        profs_raw = df.filter("rtype = 'profile'")
        if not profs_raw.isEmpty():
            if a.mode == "bounded":
                profs = profs_raw.select(
                    "run_id", "region_cell",
                    F.timestamp_millis("event_ms").alias("slot_start"),
                    "n_1d", "n_7d", "n_30d", "n_m3_30d",
                    "max_mag_7d", "hours_since_m3", "rate_ratio_7d", "fault_km",
                    F.lit(rv).alias("rule_version"),
                    common.dt_col("event_ms").alias("dt"),
                )
            else:
                profs = profs_raw.select(
                    "run_id", "region_cell",
                    F.col("event_ms").alias("slot_start_ms"),
                    "n_1d", "n_7d", "n_30d", "n_m3_30d",
                    "max_mag_7d", "hours_since_m3", "rate_ratio_7d", "fault_km",
                    "is_warmup", "emitted_wall_ms",
                    F.lit(rv).alias("rule_version"),
                    common.dt_col("event_ms").alias("dt"),
                )
            w.write(profs, f"region_profiles_{sfx}", ["rule_version", "dt"], batch_id)

        if model is not None:
            preds_raw = df.filter("rtype = 'prediction'")
            if not preds_raw.isEmpty():
                preds = preds_raw.select(
                    "run_id",
                    F.col("region_cell").alias("entity_id"),
                    "features", "prediction", "baseline",
                    F.lit(None).cast("boolean").alias("alerted"),
                    "is_warmup", "event_ms",
                    F.lit(None).cast("bigint").alias("third_chunk_arrival_wall_ms"),
                    F.lit(None).cast("bigint").alias("ready_wall_ms"),
                    "emitted_wall_ms",
                    F.lit(model["model_name"]).alias("model_name"),
                    F.lit(model["model_version"]).alias("model_version"),
                    common.dt_col("event_ms").alias("dt"),
                )
                if a.mode == "bounded":
                    preds = (preds
                             .withColumn("first_trigger_event_ms", F.lit(None).cast("bigint"))
                             .withColumn("stations", F.lit(None).cast("array<string>"))
                             .withColumn("event_ts", F.timestamp_millis("event_ms")))
                w.write(preds, f"predictions_{sfx}", ["model_name", "model_version", "dt"], batch_id)

                if a.predictions_topic:
                    msgs = preds.select(
                        F.col("entity_id").alias("key"),
                        F.to_json(F.struct(
                            F.lit(model["model_name"]).alias("model_name"),
                            F.lit(model["model_version"]).alias("model_version"),
                            "entity_id", "event_ms", "prediction", "baseline", "is_warmup",
                        )).alias("value"),
                    )
                    msgs.write.format("kafka").option("kafka.bootstrap.servers", common.KAFKA) \
                        .option("topic", a.predictions_topic).save()

        df.unpersist()

    return each_batch


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["live", "bounded"], required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--rule-version", default="v1")
    ap.add_argument("--catalog-topic", default="seis.catalog.feed")
    ap.add_argument("--predictions-topic", default=None, help="varsayılan: live -> seis.predictions, bounded -> yok")
    ap.add_argument("--model", default="forecast_m3_7d:v1", help="ad:versiyon ya da 'none'")
    ap.add_argument("--catalog-start", default="2019-06-04T00:00:00Z",
                    help="katalog akışı bu olay zamanından okunur (varsayılan UC3 warm-up başlangıcı)")
    ap.add_argument("--warmup-end", default=None, help="varsayılan config/rules/v1.json uc3.warmup_end")
    ap.add_argument("--end", default=None, help="olay zamanı sonu (ISO, hariç)")
    ap.add_argument("--max-offsets", type=int, default=200000)
    ap.add_argument("--interval", default="5 seconds")
    ap.add_argument("--stop-when-idle", type=int, default=0)
    ap.add_argument("--replay-speed", default="")
    ap.add_argument("--replay-offset-ms", type=int, default=None)
    a = ap.parse_args()

    if a.predictions_topic is None and a.mode == "live":
        a.predictions_topic = "seis.predictions"
    if a.predictions_topic == "none":
        a.predictions_topic = None

    rules = load_rules(a.rule_version)
    model = None if a.model == "none" else load_model(*a.model.split(":"))
    fault_km = uc3.load_fault_km(os.path.join(common.ROOT, "data"))
    warmup_end_iso = a.warmup_end or rules.get("uc3", {}).get("warmup_end", "2019-07-04T00:00:00Z")
    warmup_end_ms = uc3.iso_ms(warmup_end_iso)

    spark = common.spark_session(f"uc3-{a.mode}-{a.run_id}", shuffle_partitions=1)
    spark.sparkContext.setLogLevel("WARN")
    with record_run(spark, a, rules, run_kind=f"uc3-{a.mode}") as info:
        if model:
            info.model_versions = f"{model['model_name']}:{model['model_version']}"
            info.feature_version = model["feature_version"]
        q = common.run_trigger(
            build(spark, a, rules, model, fault_km, warmup_end_ms)
            .writeStream.foreachBatch(sink(a, rules, model, spark))
            .option("checkpointLocation", common.checkpoint_dir(a.run_id, "uc3"))
            .queryName(f"uc3_{a.run_id}"),
            a.mode, a.interval,
        ).start()
        info.query = q
        common.await_query(q, a.stop_when_idle)


if __name__ == "__main__":
    main()
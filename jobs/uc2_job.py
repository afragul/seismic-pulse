"""UC2 (+UC4) Spark job: seis.triggers.<rv> + seis.catalog.feed -> candidates, predictions.

Live    : spark-submit jobs/uc2_job.py --mode live    --run-id live-uc2-001
Bounded : spark-submit jobs/uc2_job.py --mode bounded --run-id bnd-uc2-001

İş mantığı pulse/uc2.py (tests/test_uc2.py). Tek anahtarlı keyed state ('net'): association ağın
tamamına bakar (150 km yarıçap ağın neredeyse tamamı), hacim düşük (tetikler, katalog yayınları).
Spark watermark'ı ve timer kullanılmaz: iki akışın saatleri (tetik heartbeat'i ve katalog zamanı)
mesajların kendisinden türetilir; bu yüzden sonuç batch sınırlarından bağımsızdır.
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
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, IntegerType, LongType,  # noqa: E402
                               MapType, StringType, StructField, StructType)

from jobs import common  # noqa: E402
from jobs.provenance import record_run  # noqa: E402
from pulse.config import load_rules  # noqa: E402
from pulse.ml import load_model  # noqa: E402

OUT_COLS = [("rtype", StringType()), ("candidate_id", StringType()), ("state", StringType()),
            ("first_trigger_event_ms", LongType()), ("stations", ArrayType(StringType())),
            ("catalog_event_id", StringType()), ("catalog_version", IntegerType()), ("event_ms", LongType()),
            ("n_stations", IntegerType()), ("features", MapType(StringType(), DoubleType())),
            ("prediction", DoubleType()), ("baseline", DoubleType()), ("alerted", BooleanType()), ("alert_tier", StringType()),
            ("third_chunk_arrival_wall_ms", LongType()), ("ready_wall_ms", LongType()),
            ("stats_json", StringType()), ("emitted_wall_ms", LongType())]
OUT_SCHEMA = StructType([StructField(n, t) for n, t in OUT_COLS])
STATE_CHUNK_SCHEMA = StructType([
    StructField("idx", IntegerType()),
    StructField("chunk", StringType()),
])
CHUNK_SIZE = 16384  # 16 KB: Spark 4.0 state server büyük tekil ValueState pickle hatasını önler

# Ridgecrest çevresi: ağın 150 km'si + pay. Bölge dışı yayınlar UC2'ye hiç girmez (UC3 hepsini okur).
CAT_BOX = {"lat": (33.0, 38.6), "lon": (-121.0, -114.2)}


class UC2Processor(StatefulProcessor):
    def __init__(self, rules: dict, model: dict, stations_csv: str):
        self.rules, self.model, self.stations_csv = rules, model, stations_csv

    def init(self, handle: StatefulProcessorHandle) -> None:
        from pulse.uc2 import Network
        self.Network = Network
        self.state = handle.getListState("network_chunks", STATE_CHUNK_SCHEMA)
        self.sta = {k: (float(v["lat"]), float(v["lon"])) for k, v in common.load_stations(self.stations_csv).items()}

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
        rx = common.now_ms()
        net = self.Network(self.sta, self.rules, self.model, self._load_state())
        batch = pd.concat(list(rows), ignore_index=True).sort_values(["src", "kpart", "koff"])
        for src, val in zip(batch["src"], batch["value"]):
            m = json.loads(val)
            if m.get("type") == "heartbeat":  # iki akışın heartbeat'leri ayrı saatleri ilerletir
                m["type"] = "trig_heartbeat" if src == 0 else "cat_heartbeat"
            net.on_message(m, rx)
        out = net.step(rx)
        self._save_state(net.to_state())
        wall = common.now_ms()
        recs = [{"rtype": "stats", "stats_json": json.dumps(dict(net.stats, trig_wm=net.trig_wm, cat_wm=net.cat_wm,
                                                                  open=len(net.open), cands=len(net.cands))),
                 "emitted_wall_ms": wall}]
        for o in out:
            r = {k: o.get(k) for k, _ in OUT_COLS}  # olmayan alanlar açıkça None (NaN değil)
            r["rtype"], r["emitted_wall_ms"] = o["type"], wall
            if o["type"] == "prediction":
                r["candidate_id"], r["n_stations"] = o["entity_id"], 3
            recs.append(r)
        recs[0] = {k: recs[0].get(k) for k, _ in OUT_COLS}
        yield pd.DataFrame(recs, columns=[n for n, _ in OUT_COLS], dtype=object)

    def close(self) -> None:
        pass


def build(spark, a, rules, model):
    trig = (common.kafka_stream(spark, a.triggers_topic, a.mode, max_offsets=a.max_offsets)
            .select(F.lit(0).alias("src"), F.col("partition").alias("kpart"), F.col("offset").alias("koff"),
                    F.col("value").cast("string").alias("value"), F.col("timestamp")))
    cat = (common.kafka_stream(spark, "seis.catalog.feed", a.mode,
                               start_ms=common_iso(a.catalog_start), max_offsets=a.max_offsets)
           .select(F.lit(1).alias("src"), F.col("partition").alias("kpart"), F.col("offset").alias("koff"),
                   F.col("value").cast("string").alias("value"), F.col("timestamp")))
    # bölge dışı yayınları erken at (heartbeat ve slot tick'ler kalır: katalog saati onlarla ilerler)
    lat = F.get_json_object("value", "$.lat").cast("double")
    lon = F.get_json_object("value", "$.lon").cast("double")
    cat = cat.filter((F.get_json_object("value", "$.type") != "publication") |
                     (lat.between(*CAT_BOX["lat"]) & lon.between(*CAT_BOX["lon"])))
    if a.end:
        end_ms = common_iso(a.end)
        # Spark Kafka sink'i seis.triggers mesajlarına duvar saati (2026) bastığı için JSON olay zamanına bakılır
        trig_ev_ms = F.coalesce(
            F.get_json_object("value", "$.trigger_event_ms").cast("long"),
            F.get_json_object("value", "$.ready_event_ms").cast("long"),
            F.get_json_object("value", "$.event_ms").cast("long"),
        )
        trig = trig.filter(trig_ev_ms < F.lit(end_ms))
        cat = cat.filter(F.col("timestamp") < F.timestamp_millis(F.lit(end_ms)))
    both = trig.unionByName(cat).drop("timestamp").withColumn("k", F.lit("net"))
    return both.groupBy("k").transformWithStateInPandas(
        statefulProcessor=UC2Processor(rules, model, os.path.join(common.ROOT, "data", "stations.csv")),
        outputStructType=OUT_SCHEMA, outputMode="Append", timeMode="None")


def common_iso(s: str) -> int:
    from datetime import datetime
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def sink(a, rules, model, spark):
    w = common.TableWriter(spark, a.run_id, a.mode)
    rv = rules["rule_version"]
    sfx = "avro" if a.mode == "live" else "pq"

    def each_batch(df, batch_id):
        df = df.withColumn("run_id", F.lit(a.run_id)).persist()
        cands = (df.filter("rtype = 'candidate'")
                 .select("run_id", "candidate_id", "state", "first_trigger_event_ms", "stations", "catalog_event_id",
                         "catalog_version", "event_ms", "n_stations", "emitted_wall_ms")
                 .withColumn("rule_version", F.lit(rv)).withColumn("dt", common.dt_col("first_trigger_event_ms")))
        preds = (df.filter("rtype = 'prediction'")
                 .select("run_id", F.col("candidate_id").alias("entity_id"), "features", "prediction", "baseline",
                         "alerted", F.lit(False).alias("is_warmup"), "event_ms", "third_chunk_arrival_wall_ms",
                         "ready_wall_ms", "emitted_wall_ms", "first_trigger_event_ms", "stations", "alert_tier")
                 .withColumn("model_name", F.lit(model["model_name"]))
                 .withColumn("model_version", F.lit(model["model_version"]))
                 .withColumn("dt", common.dt_col("event_ms")))
        stats = (df.filter("rtype = 'stats'").select("run_id", "stats_json", "emitted_wall_ms")
                 .withColumn("batch_id", F.lit(batch_id)).withColumn("dt", common.dt_col("emitted_wall_ms")))
        if a.mode == "bounded":
            cands = cands.withColumn("first_trigger_event_ts", F.timestamp_millis("first_trigger_event_ms"))
            preds = preds.withColumn("event_ts", F.timestamp_millis("event_ms"))
        w.write(cands, f"candidates_{sfx}", ["rule_version", "dt"], batch_id)
        w.write(preds, f"predictions_{sfx}", ["model_name", "model_version", "dt"], batch_id)
        w.write(stats, f"uc2_stats_{sfx}", ["dt"], batch_id)
        if a.candidates_topic:  # demo/izleme: aday geçişleri ve alarmlar
            msgs = (cands.select(F.col("candidate_id").alias("key"),
                                 F.to_json(F.struct("candidate_id", "state", "first_trigger_event_ms", "stations",
                                                    "catalog_event_id", "catalog_version")).alias("value"))
                    .unionByName(preds.select(F.col("entity_id").alias("key"),
                                              F.to_json(F.struct(F.lit("UC4_ALERT").alias("state"), "entity_id",
                                                                 "prediction", "alerted", "alert_tier",
                                                                 "event_ms")).alias("value"))))
            msgs.write.format("kafka").option("kafka.bootstrap.servers", common.KAFKA) \
                .option("topic", a.candidates_topic).save()
        df.unpersist()

    return each_batch


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["live", "bounded"], required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--rule-version", default="v1")
    ap.add_argument("--triggers-topic", default=None, help="varsayılan seis.triggers.<rule_version>")
    ap.add_argument("--candidates-topic", default=None, help="varsayılan: live -> seis.candidates.<rv>, bounded -> yok")
    ap.add_argument("--model", default="eew_magnitude:v0", help="UC4 modeli ad:versiyon (models/ altında)")
    ap.add_argument("--catalog-start", default="2019-06-27T00:00:00Z",
                    help="katalog akışı bu olay zamanından okunur (eşleştirme penceresi 8 gün geriye bakar)")
    ap.add_argument("--end", help="olay zamanı sonu (ISO, hariç)")
    ap.add_argument("--max-offsets", type=int, default=200000)
    ap.add_argument("--interval", default="5 seconds")
    ap.add_argument("--stop-when-idle", type=int, default=0)
    ap.add_argument("--replay-speed", default="")
    ap.add_argument("--replay-offset-ms", type=int, default=None)
    ap.add_argument("--lateness-ms", type=int,
                    help="yalnız experiment_runs kaydı için: UC2 L'yi kullanmaz, UC1'e verilen değer aynen kaydedilir")
    a = ap.parse_args()
    a.triggers_topic = a.triggers_topic or f"seis.triggers.{a.rule_version}"
    if a.candidates_topic is None and a.mode == "live":
        a.candidates_topic = f"seis.candidates.{a.rule_version}"
    if a.candidates_topic == "none":
        a.candidates_topic = None
    rules = load_rules(a.rule_version, **({"lateness_ms": a.lateness_ms} if a.lateness_ms is not None else {}))
    model = load_model(*a.model.split(":"))

    spark = common.spark_session(f"uc2-{a.mode}-{a.run_id}", shuffle_partitions=1)
    spark.sparkContext.setLogLevel("WARN")
    with record_run(spark, a, rules, run_kind=f"uc2-{a.mode}") as info:
        info.model_versions = f"{model['model_name']}:{model['model_version']}"
        info.feature_version = model["feature_version"]
        q = common.run_trigger(
            build(spark, a, rules, model).writeStream.foreachBatch(sink(a, rules, model, spark))
            .option("checkpointLocation", common.checkpoint_dir(a.run_id, "uc2")).queryName(f"uc2_{a.run_id}"),
            a.mode, a.interval).start()
        info.query = q
        common.await_query(q, a.stop_when_idle)


if __name__ == "__main__":
    main()
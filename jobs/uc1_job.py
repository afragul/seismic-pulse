"""UC1 Spark job: seis.waveform.chunks -> triggers, station health, late chunks (+ seis.triggers topic).

Live    : spark-submit jobs/uc1_job.py --mode live    --run-id live-dev-001
Bounded : spark-submit jobs/uc1_job.py --mode bounded --run-id bnd-dev-001 --start 2019-07-06T03:00:00Z --end 2019-07-06T04:00:00Z

Aynı sorgu iki modda çalışır; tek fark trigger (processingTime / availableNow) ve çıktı biçimi
(Avro / Parquet). İş mantığı pulse/uc1.py içindedir (fixture testleri tests/ altında).

Zaman: Kafka timestamp = parçanın başlangıcı (olay zamanı). Heartbeat'ler watermark'ı ilerletir
(withWatermark'tan SONRA filtrelenir, böylece sessiz istasyonların timer'ları da çalışır) ama sinyale girmez.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Iterator

import pandas as pd

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle  # noqa: E402
from pyspark.sql.types import (ArrayType, DoubleType, IntegerType, LongType, StringType,  # noqa: E402
                               StructField, StructType)

from jobs import common  # noqa: E402
from jobs.provenance import record_run  # noqa: E402
from pulse.config import load_rules  # noqa: E402

CHUNK_JSON = StructType([
    StructField("type", StringType()), StructField("event_ms", LongType()),
    StructField("seed_id", StringType()), StructField("start_event_ms", LongType()),
    StructField("sampling_rate", DoubleType()), StructField("samples", ArrayType(IntegerType())),
])

OUT_COLS = [("rtype", StringType(), ""), ("seed_id", StringType(), ""), ("trigger_id", StringType(), ""),
            ("kind", StringType(), ""), ("trigger_event_ms", LongType(), 0), ("peak_ratio", DoubleType(), 0.0),
            ("minute_event_ms", LongType(), 0), ("chunks", IntegerType(), 0), ("duplicates", IntegerType(), 0),
            ("chunks_too_late", IntegerType(), 0), ("gap_seconds", DoubleType(), 0.0),
            ("mean_delay_ms", DoubleType(), 0.0), ("late_start_ms", LongType(), 0), ("n_samples", IntegerType(), 0),
            ("pd", DoubleType(), 0.0), ("tauc", DoubleType(), 0.0), ("ready_event_ms", LongType(), 0),
            ("wm_ms", LongType(), 0),             # rtype='wm': bu çağrıdaki global watermark (heartbeat için)
            ("received_wall_ms", LongType(), 0),  # p3s: pencereyi tamamlayan parçanın geliş saati (UC4 third_chunk_arrival)
            ("emitted_wall_ms", LongType(), 0)]
OUT_SCHEMA = StructType([StructField(n, t) for n, t, _ in OUT_COLS])
STATE_SCHEMA = StructType([StructField("json", StringType())])


class UC1Processor(StatefulProcessor):
    """seed_id başına keyed state: pulse.uc1.Channel'ın JSON hali + bir event-time timer."""

    def __init__(self, rules: dict, stations_csv: str, realtime_offset_ms=None):
        self.rules, self.stations_csv, self.realtime_offset_ms = rules, stations_csv, realtime_offset_ms

    def init(self, handle: StatefulProcessorHandle) -> None:
        from pulse import uc1  # executor tarafında içe aktar
        self.Channel, self.uc1 = uc1.Channel, uc1
        self.handle = handle
        self.state = handle.getValueState("channel", STATE_SCHEMA)
        self.sens = {k: float(v["sensitivity_counts_per_m_s"]) for k, v in common.load_stations(self.stations_csv).items()}

    # -------------------------------------------------------------- yardımcılar
    def _load(self, seed_id):
        st = self.state.get() if self.state.exists() else None
        return self.Channel(seed_id, self.sens.get(seed_id, 6.0e8), self.rules, json.loads(st[0]) if st else None)

    def _save_and_rearm(self, ch, fired=None):
        for t in list(self.handle.listTimers()):
            if t != fired:  # tetiklenen timer'ı Spark zaten siler
                self.handle.deleteTimer(t)
        nxt = ch.next_timer_ms()
        if nxt is not None:
            self.handle.registerTimer(int(nxt))
        self.state.update((json.dumps(ch.to_state(), separators=(",", ":")),))

    def _frame(self, seed_id, recs, received_wall, wm_ms) -> pd.DataFrame:
        wall = common.now_ms()
        rows = [dict({n: d for n, _, d in OUT_COLS}, rtype="wm", seed_id=seed_id, wm_ms=wm_ms,
                     received_wall_ms=received_wall, emitted_wall_ms=wall)]
        for r in recs:
            row = {n: d for n, _, d in OUT_COLS}
            row.update(seed_id=seed_id, emitted_wall_ms=wall, received_wall_ms=received_wall, rtype=r["type"])
            if r["type"] == "late":
                row.update(late_start_ms=r["start_event_ms"], n_samples=r["n_samples"])
            else:
                row.update({k: v for k, v in r.items() if k != "type" and k in row})
            rows.append(row)
        return pd.DataFrame(rows, columns=[n for n, _, _ in OUT_COLS])

    # -------------------------------------------------------------- olaylar
    def handleInputRows(self, key, rows: Iterator[pd.DataFrame], timerValues) -> Iterator[pd.DataFrame]:
        received = common.now_ms()
        seed_id = key[0]
        ch = self._load(seed_id)
        batch = pd.concat(list(rows), ignore_index=True).sort_values(["kpart", "koff"])  # Kafka sırası, deterministik
        out = []
        for r in batch.itertuples(index=False):
            end = self.uc1.chunk_end_ms(int(r.start_event_ms), len(r.samples), float(r.sampling_rate))
            out += ch.on_chunk({"start_event_ms": int(r.start_event_ms), "sampling_rate": float(r.sampling_rate),
                                "samples": r.samples.tolist() if hasattr(r.samples, "tolist") else list(r.samples),
                                "rx_wall_ms": self.uc1.arrival_wall_ms(received, end, self.realtime_offset_ms)},
                               defer=True)
        out += ch.flush_dsp()  # batch'teki tüm parçalar için tek (birleştirilmiş) DSP geçişi
        self._save_and_rearm(ch)
        yield self._frame(seed_id, out, received, int(timerValues.getCurrentWatermarkInMs()))

    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo) -> Iterator[pd.DataFrame]:
        # Kanal sessiz kaldı ama global watermark ilerledi: tampondaki parçaları serbest bırak.
        received = common.now_ms()
        seed_id = key[0]
        ch = self._load(seed_id)
        # Watermark'a kadar olan her şey bırakılır (yalnız timer zamanına kadar değil): aksi halde
        # yeni kurulan timer aynı batch'te tetiklenmez ve her batch tek parça ilerler.
        fired = int(expiredTimerInfo.getExpiryTimeInMs())
        out = ch.on_time(max(fired, int(timerValues.getCurrentWatermarkInMs())))
        self._save_and_rearm(ch, fired)
        yield self._frame(seed_id, out, received, int(timerValues.getCurrentWatermarkInMs()))

    def close(self) -> None:
        pass


def build(spark, a, rules):
    src = common.kafka_stream(spark, a.topic, a.mode,
                              start_ms=common_iso(a.start) if a.start else None, max_offsets=a.max_offsets)
    parsed = (src.select(F.from_json(F.col("value").cast("string"), CHUNK_JSON).alias("v"),
                         F.col("timestamp").alias("event_ts"), F.col("partition").alias("kpart"),
                         F.col("offset").alias("koff"))
              .select("v.*", "event_ts", "kpart", "koff"))
    if a.end:
        parsed = parsed.filter(F.col("event_ts") < F.timestamp_millis(F.lit(common_iso(a.end))))
    chunks = (parsed.withWatermark("event_ts", f"{a.watermark_delay_s} seconds")
              # Heartbeat'ler burada atılır. DİKKAT: düz `type IS NULL` filtresini Spark optimizer'ı
              # watermark'ın ALTINA iter (predicate pushdown) ve heartbeat'ler watermark'a hiç ulaşmaz.
              # Koşul event_ts'e referans verdiği için optimizer onu watermark'ın altına taşıyamaz.
              .filter(F.expr("CASE WHEN type IS NULL THEN event_ts END IS NOT NULL"))
              .select("seed_id", "start_event_ms", "sampling_rate", "samples", "kpart", "koff"))
    return chunks.groupBy("seed_id").transformWithStateInPandas(
        statefulProcessor=UC1Processor(rules, os.path.join(common.ROOT, "data", "stations.csv"),
                                       a.replay_offset_ms if a.replay_speed in ("1", "1.0") else None),
        outputStructType=OUT_SCHEMA, outputMode="Append", timeMode="EventTime")


def common_iso(s: str) -> int:
    from datetime import datetime
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def sink(a, rules, spark):
    w = common.TableWriter(spark, a.run_id, a.mode)
    rv = rules["rule_version"]
    sfx = "avro" if a.mode == "live" else "pq"

    def each_batch(df, batch_id):
        df = df.withColumn("run_id", F.lit(a.run_id)).persist()
        trig = (df.filter("rtype = 'trigger'")
                .select("run_id", "trigger_id", "seed_id", "kind", "trigger_event_ms", "peak_ratio", "emitted_wall_ms")
                .withColumn("rule_version", F.lit(rv)).withColumn("dt", common.dt_col("trigger_event_ms")))
        health = (df.filter("rtype = 'health'")
                  .select("run_id", "seed_id", "minute_event_ms", "chunks", "duplicates", "chunks_too_late",
                          "gap_seconds", F.round("mean_delay_ms").cast("long").alias("mean_delay_ms"))
                  .withColumn("dt", common.dt_col("minute_event_ms")))
        late = (df.filter("rtype = 'late'")
                .select("run_id", "seed_id", "late_start_ms", "n_samples", "emitted_wall_ms")
                .withColumn("rule_version", F.lit(rv)).withColumn("dt", common.dt_col("late_start_ms")))
        p3s = (df.filter("rtype = 'p3s'")
               .select("run_id", "trigger_id", "seed_id", "trigger_event_ms", "pd", "tauc", "ready_event_ms",
                       "received_wall_ms", "emitted_wall_ms")
               .withColumn("rule_version", F.lit(rv)).withColumn("dt", common.dt_col("trigger_event_ms")))
        if a.mode == "bounded":  # Parquet'te zamanlar TIMESTAMP olarak da durur
            trig = trig.withColumn("trigger_event_ts", F.timestamp_millis("trigger_event_ms"))
            health = health.withColumn("minute_event_ts", F.timestamp_millis("minute_event_ms"))
            p3s = p3s.withColumn("trigger_event_ts", F.timestamp_millis("trigger_event_ms"))
        w.write(trig, f"triggers_{sfx}", ["rule_version", "dt"], batch_id,
                os.path.join(common.CONTRACT_AVRO, "triggers_avro.avsc"))
        w.write(health, f"station_health_{sfx}", ["dt"], batch_id,
                os.path.join(common.CONTRACT_AVRO, "station_health_avro.avsc"))
        w.write(late, f"late_chunks_{sfx}", ["rule_version", "dt"], batch_id)
        w.write(p3s, f"p3s_features_{sfx}", ["rule_version", "dt"], batch_id)
        if a.triggers_topic:
            publish_triggers(df, a.triggers_topic, rv, int(rules["uc1"]["lateness_ms"]))
        df.unpersist()

    return each_batch


def publish_triggers(df, topic, rv, lateness_ms):
    """seis.triggers.<rule_version>: UC2'nin girdisi. Tek JSON biçimi, 'type' alanıyla:
       trigger  {trigger_id, seed_id, kind, trigger_event_ms, peak_ratio}          ts = trigger_event_ms
       p3s      {trigger_id, seed_id, trigger_event_ms, pd, tauc, ready_event_ms,
                 received_wall_ms}                                                  ts = ready_event_ms
       heartbeat{event_ms}  bundan sonra gelecek tetiklerin olay zamanı alt sınırı:
                 UC1 watermark'ı - L - 2 s (tamponda bekleyen parçalar bu kadar geriden gelebilir)
    Kafka yazımı en az bir kezdir: yeniden çalışan batch aynı mesajları tekrar yazabilir,
    UC2 trigger_id ile tekilleştirir."""
    msgs = (df.filter("rtype IN ('trigger', 'p3s')")
            .select(F.col("seed_id").alias("key"),
                    F.when(F.col("rtype") == "trigger",
                           F.to_json(F.struct(F.lit("trigger").alias("type"), "trigger_id", "seed_id", "kind",
                                              "trigger_event_ms", "peak_ratio", F.lit(rv).alias("rule_version"))))
                    .otherwise(F.to_json(F.struct(F.lit("p3s").alias("type"), "trigger_id", "seed_id",
                                                  "trigger_event_ms", "pd", "tauc", "ready_event_ms",
                                                  "received_wall_ms"))).alias("value"),
                    F.timestamp_millis(F.when(F.col("rtype") == "trigger", F.col("trigger_event_ms"))
                                       .otherwise(F.col("ready_event_ms"))).alias("timestamp")))
    hb = (df.filter("rtype = 'wm' AND wm_ms > 0").agg(F.max("wm_ms").alias("wm"))
          .filter(F.col("wm").isNotNull())
          .select(F.lit(None).cast("string").alias("key"),
                  F.to_json(F.struct(F.lit("heartbeat").alias("type"),
                                     (F.col("wm") - lateness_ms - 2000).alias("event_ms"))).alias("value"),
                  F.timestamp_millis(F.col("wm") - lateness_ms - 2000).alias("timestamp")))
    (msgs.unionByName(hb).write.format("kafka").option("kafka.bootstrap.servers", common.KAFKA)
     .option("topic", topic).save())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["live", "bounded"], required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--topic", default="seis.waveform.chunks", help="kaynak topic (spike için spike.chunks)")
    ap.add_argument("--rule-version", default="v1")
    ap.add_argument("--lateness-ms", type=int, help="kuraldaki L'yi ezer (geç-veri deneyi)")
    ap.add_argument("--start", help="olay zamanı başlangıcı (ISO); yoksa topic'in başından")
    ap.add_argument("--end", help="olay zamanı sonu (ISO, hariç)")
    ap.add_argument("--watermark-delay-s", type=int, default=30)
    ap.add_argument("--max-offsets", type=int, default=200000)
    ap.add_argument("--interval", default="5 seconds", help="live micro-batch aralığı")
    ap.add_argument("--triggers-topic", default=None,
                    help="varsayılan: live -> seis.triggers.<rule_version>, bounded -> yok ('none' = yazma)")
    ap.add_argument("--stop-when-idle", type=int, default=0, help="live: art arda N boş batch'te dur (0 = asla)")
    ap.add_argument("--replay-speed", default="", help="experiment_runs için (producer'ın --speed değeri)")
    ap.add_argument("--replay-offset-ms", type=int, default=None)
    a = ap.parse_args()
    if a.triggers_topic is None and a.mode == "live":
        a.triggers_topic = f"seis.triggers.{a.rule_version}"
    if a.triggers_topic == "none":
        a.triggers_topic = None
    over = {"lateness_ms": a.lateness_ms} if a.lateness_ms is not None else {}
    rules = load_rules(a.rule_version, **over)

    spark = common.spark_session(f"uc1-{a.mode}-{a.run_id}")
    spark.sparkContext.setLogLevel("WARN")
    with record_run(spark, a, rules, run_kind=f"uc1-{a.mode}") as info:
        q = common.run_trigger(
            build(spark, a, rules).writeStream.foreachBatch(sink(a, rules, spark))
            .option("checkpointLocation", common.checkpoint_dir(a.run_id, "uc1")).queryName(f"uc1_{a.run_id}"),
            a.mode, a.interval).start()
        info.query = q
        common.await_query(q, a.stop_when_idle)


if __name__ == "__main__":
    main()

"""Spark tarafı ortak parçalar: oturum, Kafka kaynağı, idempotent HDFS yazıcı.

Live ve bounded koşu aynı sorguyu kullanır; tek fark:
  live    : trigger = processingTime, çıktı Avro  -> /seismic/live/<tablo>_avro
  bounded : trigger = availableNow,   çıktı Parquet -> /seismic/bounded/<tablo>_pq
"""
from __future__ import annotations

import json
import os
import time
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")
HDFS = os.environ.get("HDFS_URI", "hdfs://namenode:8020")
SEISMIC = f"{HDFS}/seismic"
CONTRACT_AVRO = os.path.join(ROOT, "contract", "avro")


def spark_session(app: str, shuffle_partitions: int = 12) -> SparkSession:
    return (SparkSession.builder.appName(app)
            .config("spark.sql.shuffle.partitions", shuffle_partitions)
            .config("spark.sql.session.timeZone", "UTC")
            # transformWithState RocksDB state store ister
            .config("spark.sql.streaming.stateStore.providerClass",
                    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
            .config("spark.sql.streaming.multipleWatermarkPolicy", "min")
            # Kurs scorer'ı fastavro kullanır: deflate yerleşik, snappy ek kütüphane (cramjam) ister
            .config("spark.sql.avro.compression.codec", "deflate")
            .getOrCreate())


def kafka_stream(spark: SparkSession, topic: str, mode: str, start_ms: Optional[int] = None,
                 max_offsets: Optional[int] = None) -> DataFrame:
    """Kafka kaynağı. start_ms verilirse o olay zamanından (Kafka timestamp) başlar."""
    r = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA)
         .option("subscribe", topic)
         .option("failOnDataLoss", "false"))
    if start_ms is not None:
        r = r.option("startingTimestamp", str(start_ms))
    else:
        r = r.option("startingOffsets", "earliest")
    if max_offsets:
        r = r.option("maxOffsetsPerTrigger", str(max_offsets))
    return r.load()


def run_trigger(writer, mode: str, interval: str = "5 seconds"):
    return writer.trigger(availableNow=True) if mode == "bounded" else writer.trigger(processingTime=interval)


def checkpoint_dir(run_id: str, query: str) -> str:
    return f"{HDFS}/checkpoints/{run_id}/{query}"


# ------------------------------------------------------------------ idempotent yazıcı
class TableWriter:
    """foreachBatch içinden çağrılır. Her batch'in dosyaları önce _staging'e yazılır,
    sonra '<run_id>-b<batch_id>-' önekiyle tablo klasörüne taşınır; aynı önekli eski dosyalar
    önce silinir. Böylece yeniden başlatmada tekrar çalışan batch kopya üretmez (exactly-once dosya çıktısı)."""

    def __init__(self, spark: SparkSession, run_id: str, mode: str):
        self.spark, self.run_id, self.mode = spark, run_id, mode
        jvm = spark._jvm
        self.Path = jvm.org.apache.hadoop.fs.Path
        self.fs = self.Path(SEISMIC).getFileSystem(spark._jsc.hadoopConfiguration())

    def table_path(self, table: str) -> str:
        return f"{SEISMIC}/{self.mode}/{table}"

    def write(self, df: DataFrame, table: str, partition_cols: List[str], batch_id: int,
              avro_schema_file: Optional[str] = None):
        fmt = "avro" if self.mode == "live" else "parquet"
        prefix = f"{self.run_id}-b{batch_id:09d}-"
        base = self.table_path(table)
        staging = f"{SEISMIC}/_staging/{self.mode}/{table}/{self.run_id}/{batch_id}"
        # 1) bu batch'in eski dosyaları (önceki denemeden kalmışsa) silinir
        for st in self.fs.globStatus(self.Path(base + "/" + "/".join(["*"] * len(partition_cols)) + f"/{prefix}*")) or []:
            self.fs.delete(st.getPath(), False)
        w = df.write.mode("overwrite").format(fmt).partitionBy(*partition_cols)
        if fmt == "avro" and avro_schema_file:
            w = w.option("avroSchema", avro_schema_without(avro_schema_file, partition_cols))
        w.save(staging)
        # 2) staging'deki part dosyaları tabloya taşınır
        it = self.fs.listFiles(self.Path(staging), True)
        while it.hasNext():
            p = it.next().getPath()
            name = p.getName()
            if not name.startswith("part-"):
                continue
            rel = p.getParent().toString()[len(self.fs.makeQualified(self.Path(staging)).toString()):].lstrip("/")
            dest_dir = self.Path(f"{base}/{rel}") if rel else self.Path(base)
            self.fs.mkdirs(dest_dir)
            # rename başarısızsa False döner (hata fırlatmaz): kontrol etmeden staging silinirse veri kaybolur.
            # Hata fırlatınca batch başarısız olur, staging yerinde kalır ve Spark aynı batch'i yeniden dener.
            if not self.fs.rename(p, self.Path(dest_dir, prefix + name)):
                raise OSError(f"{table}: {p} -> {dest_dir}/{prefix}{name} taşınamadı, staging silinmedi")
        self.fs.delete(self.Path(staging), True)


def avro_schema_without(path: str, drop: List[str]) -> str:
    """Kontrat .avsc dosyasını okur (partition kolonları dosyada değil klasör adında durur)."""
    with open(path) as f:
        s = json.load(f)
    s["fields"] = [x for x in s["fields"] if x["name"] not in drop]
    return json.dumps(s)


def dt_col(ms_col: str):
    return F.date_format(F.timestamp_millis(F.col(ms_col)), "yyyy-MM-dd")


def now_ms() -> int:
    return int(time.time() * 1000)


def load_stations(path: Optional[str] = None) -> Dict[str, dict]:
    import csv
    with open(path or os.path.join(ROOT, "data", "stations.csv")) as f:
        return {r["seed_id"]: r for r in csv.DictReader(f)}


def await_query(q, stop_when_idle: int = 0, poll_s: int = 10):
    """Live koşuda stop_when_idle > 0 ise: art arda o kadar yoklamada Spark "yeni veri yok" diyorsa ve
    son batch'ten beri girdi gelmemişse durdurur. (Watermark kullanmayan sorgularda Spark veri yokken hiç
    batch çalıştırmaz, bu yüzden "boş batch" saymak yetmez.) Semantiği değiştirmez."""
    if not stop_when_idle:
        q.awaitTermination()
        return
    idle, last_batch = 0, None
    while q.isActive:
        q.awaitTermination(poll_s)
        p, st = q.lastProgress, q.status
        if p and p["batchId"] != last_batch:
            last_batch = p["batchId"]
            print(f"batch {p['batchId']}: {p['numInputRows']} satır, "
                  f"{p.get('processedRowsPerSecond', 0):.0f} satır/s, watermark {p.get('eventTime', {}).get('watermark')}",
                  flush=True)
            if p["numInputRows"] > 0:
                idle = 0
                continue
        if not st["isDataAvailable"] and not st["isTriggerActive"]:
            idle += 1
        else:
            idle = 0
        if idle >= stop_when_idle:
            print(f"{idle} yoklamadır yeni veri yok: durduruluyor", flush=True)
            q.stop()

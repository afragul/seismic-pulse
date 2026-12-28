"""experiment_runs: her koşu bir satır (Parquet, /seismic/bounded/experiment_runs/)."""
from __future__ import annotations

import json
import os
import sys
from contextlib import contextmanager
from datetime import datetime, timezone

from jobs import common

ASSETS_VERSION = "course-assets-v1"


def code_commit() -> str:
    """git yoksa da çalışır (Spark konteynerinde git kurulu değil): .git'i doğrudan okur."""
    g = os.path.join(common.ROOT, ".git")
    try:
        head = open(os.path.join(g, "HEAD")).read().strip()
        if head.startswith("ref: "):
            ref = os.path.join(g, head[5:])
            return open(ref).read().strip()[:12] if os.path.exists(ref) else "no-commit"
        return head[:12]
    except OSError:
        return "unknown"


class RunInfo:
    query = None
    feature_version = ""
    model_versions = ""


@contextmanager
def record_run(spark, a, rules, run_kind: str):
    info = RunInfo()
    start = datetime.now(timezone.utc)
    try:
        yield info
    finally:
        offsets = ""
        q = info.query
        try:
            if q is not None:
                if q.lastProgress:
                    offsets = json.dumps({s["description"]: s.get("endOffset") for s in q.lastProgress["sources"]})
                else:
                    print(f"UYARI [{a.run_id}]: sorgu hiç batch bitirmedi, source_offsets boş yazılıyor",
                          file=sys.stderr, flush=True)
            # q None ise koşu Kafka'dan akış okumuyor (eğitim/değerlendirme): source_offsets bilerek boş.
        except Exception as e:  # noqa: BLE001  satırın yazılması offset hatası yüzünden engellenmesin
            print(f"UYARI [{a.run_id}]: Kafka offset'leri alınamadı, source_offsets boş: {e!r}",
                  file=sys.stderr, flush=True)
        row = [(a.run_id, "A-pyspark", run_kind, ASSETS_VERSION, code_commit(), rules["rule_version"],
                info.feature_version, info.model_versions, offsets, str(getattr(a, "replay_speed", "")),
                getattr(a, "replay_offset_ms", None), int(rules["uc1"]["lateness_ms"]), start,
                datetime.now(timezone.utc))]
        cols = ["run_id", "track", "run_kind", "assets_version", "code_commit", "rule_version", "feature_version",
                "model_versions", "source_offsets", "replay_speed", "replay_offset_ms", "reorder_lateness_ms",
                "start_time", "end_time"]
        schema = ("run_id string, track string, run_kind string, assets_version string, code_commit string, "
                  "rule_version string, feature_version string, model_versions string, source_offsets string, "
                  "replay_speed string, replay_offset_ms bigint, reorder_lateness_ms bigint, "
                  "start_time timestamp, end_time timestamp")
        df = spark.createDataFrame(row, schema).select(*cols)
        append_row(spark, df, a.run_id, run_kind, start)


def append_row(spark, df, run_id: str, run_kind: str, start: datetime):
    """Önce koşuya özel klasöre yazılır, sonra tabloya taşınır. Doğrudan append edilirse aynı anda biten iki job
    (ör. UC1 ve UC2) tablonun ortak _temporary klasörünü birbirinin altından siler ve bir koşunun satırı kaybolur."""
    name = f"{run_id}-{run_kind}-{int(start.timestamp() * 1000)}"
    table, staging = f"{common.SEISMIC}/bounded/experiment_runs", f"{common.SEISMIC}/_staging/experiment_runs/{name}"
    df.coalesce(1).write.mode("overwrite").parquet(staging)
    path = spark._jvm.org.apache.hadoop.fs.Path
    fs = path(staging).getFileSystem(spark._jsc.hadoopConfiguration())
    fs.mkdirs(path(table))
    part = next(s.getPath() for s in fs.listStatus(path(staging)) if s.getPath().getName().startswith("part-"))
    if not fs.rename(part, path(f"{table}/{name}.parquet")):
        raise OSError(f"experiment_runs satırı taşınamadı: {name}")
    fs.delete(path(staging), True)

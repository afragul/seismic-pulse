"""jobs/common.py::TableWriter: idempotent yazım ve başarısız HDFS taşımasında veri kaybı olmaması.

HDFS yerine yerel dosya sistemi kullanılır (SEISMIC tmp klasörüne yönlendirilir).
"""
from __future__ import annotations

import os
import sys

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from jobs import common  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-table-writer")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def writer(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(common, "SEISMIC", f"file://{tmp_path}")
    return common.TableWriter(spark, "t-run", "bounded"), tmp_path


def _df(spark, n):
    return spark.createDataFrame([("2019-07-06", i) for i in range(n)], "dt string, v int")


def _table_rows(spark, tmp_path):
    return spark.read.parquet(f"file://{tmp_path}/bounded/tbl").count()


def test_write_moves_files_with_batch_prefix(spark, writer):
    w, tmp = writer
    w.write(_df(spark, 3), "tbl", ["dt"], batch_id=7)
    files = [f for f in os.listdir(tmp / "bounded" / "tbl" / "dt=2019-07-06") if f.endswith(".parquet")]
    assert files and all(f.startswith("t-run-b000000007-part-") for f in files)
    assert _table_rows(spark, tmp) == 3
    assert not (tmp / "_staging" / "bounded" / "tbl" / "t-run" / "7").exists()


def test_same_batch_again_does_not_duplicate(spark, writer):
    w, tmp = writer
    w.write(_df(spark, 3), "tbl", ["dt"], batch_id=1)
    w.write(_df(spark, 3), "tbl", ["dt"], batch_id=1)  # yeniden başlatmada aynı batch tekrar gelir
    assert _table_rows(spark, tmp) == 3


class _RenameFails:
    """Gerçek dosya sistemine yönlendirir, yalnız rename False döner (HDFS'te sessiz başarısızlık)."""

    def __init__(self, fs):
        self._fs = fs

    def rename(self, src, dst):
        return False

    def __getattr__(self, name):
        return getattr(self._fs, name)


def test_failed_rename_raises_and_keeps_staging(spark, writer):
    w, tmp = writer
    real_fs = w.fs
    w.fs = _RenameFails(real_fs)
    with pytest.raises(OSError, match="taşınamadı"):
        w.write(_df(spark, 3), "tbl", ["dt"], batch_id=2)
    staging = tmp / "_staging" / "bounded" / "tbl" / "t-run" / "2"
    assert staging.exists(), "staging silinirse batch'in verisi kaybolur"
    # Spark'ın batch'i yeniden denemesi: taşıma artık çalışıyor, kopya oluşmuyor
    w.fs = real_fs
    w.write(_df(spark, 3), "tbl", ["dt"], batch_id=2)
    assert _table_rows(spark, tmp) == 3

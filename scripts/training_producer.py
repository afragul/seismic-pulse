"""UC4 eğitim pencerelerini Kafka'ya yazar: data/training_windows -> seis.training.chunks (12 partition).

Mesaj biçimi waveform_producer ile aynıdır, bu yüzden UC1 job'ı değişmeden okur. Pencereler zaman sırasıyla
gönderilir; aynı istasyonda çakışan pencerelerde (art arda depremler) ortak örnekler bir kez gönderilir.
Sonda, son parçadan 120 s ileri bir heartbeat watermark'ı ilerletir ve tamponlar boşalır.

  python scripts/training_producer.py
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
from collections import defaultdict
from typing import Dict, Iterator, List

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path[:0] = [ROOT, os.path.join(ROOT, "seismohelpers", "python"), os.path.join(ROOT, "producers")]
import seismohelpers as sh  # noqa: E402

TOPIC, PARTITIONS = "seis.training.chunks", 12


def load_index(assets: str) -> List[dict]:
    with open(os.path.join(assets, "training_windows", "index.csv")) as f:
        return list(csv.DictReader(f))


def trim(chunk: dict, last_end: int):
    """Parçanın daha önce gönderilmiş (last_end'den eski) örneklerini atar; hepsi eskiyse None."""
    dt = 1000.0 / chunk["sampling_rate"]
    k = max(0, int(round((last_end - chunk["start_event_ms"]) / dt)))
    if k == 0:
        return chunk
    if k >= len(chunk["samples"]):
        return None
    return dict(chunk, start_event_ms=chunk["start_event_ms"] + int(round(k * dt)), samples=chunk["samples"][k:])


def training_chunks(index: List[dict], assets: str) -> Iterator[dict]:
    last: Dict[str, int] = defaultdict(int)
    for r in sorted((r for r in index if r["status"] == "ok"), key=lambda r: (int(r["window_start_ms"]), r["seed_id"])):
        for c in sh.miniseed_to_chunks(os.path.join(assets, r["path"])):
            c = trim(c, last[c["seed_id"]])
            if c is None:
                continue
            last[c["seed_id"]] = c["start_event_ms"] + int(round(len(c["samples"]) * 1000.0 / c["sampling_rate"]))
            yield c


def main():
    from replay import Sink, log_once
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--assets", default=os.path.join(ROOT, "data"))
    ap.add_argument("--out", help="Kafka yerine JSON satırları dosyasına yaz")
    ap.add_argument("--log", default="replay_log.jsonl")
    a = ap.parse_args()
    sink, n, end = Sink(a, a.topic, PARTITIONS), 0, 0
    for c in training_chunks(load_index(a.assets), a.assets):
        sink.send(c["seed_id"], c, c["start_event_ms"])
        n, end = n + 1, max(end, c["start_event_ms"])
    sink.heartbeat(end + 120_000)
    sink.close()
    log_once(a, {"producer": "training", "topic": a.topic, "chunks": n, "done": True})


if __name__ == "__main__":
    main()

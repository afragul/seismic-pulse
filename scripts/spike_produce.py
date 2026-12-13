"""Teknoloji spike'ı: fixture verisini bir test topic'ine yazar (S3 gerekmez).

  * CI.CLC..HHZ  : ordering_in_order.jsonl (6 dk, beklenen tetikler fixtures/ordering_expected.json'da)
  * CI.QUIET..HHZ: aynı sinyalin ilk 2 dakikası, sonra susar. Tamponunda kalan son parçalar ancak
                   heartbeat'lerin ilerlettiği watermark ile event-time timer'ı tetiklenirse serbest kalır.
Heartbeat'ler her olay-saniyesinde 12 partition'ın hepsine yazılır (gerçek producer gibi).

  python scripts/spike_produce.py --topic spike.chunks
"""
import argparse
import json
import os

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
PARTS = 12


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="spike.chunks")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--quiet-after-ms", type=int, default=120_000)
    a = ap.parse_args()
    adm = AdminClient({"bootstrap.servers": a.bootstrap})
    if a.topic not in adm.list_topics(timeout=10).topics:
        for f in adm.create_topics([NewTopic(a.topic, PARTS, 1, config={"retention.ms": "-1"})]).values():
            f.result()
    p = Producer({"bootstrap.servers": a.bootstrap, "enable.idempotence": True, "message.max.bytes": 2000000})
    chunks = [json.loads(x) for x in open(os.path.join(ROOT, "fixtures", "ordering_in_order.jsonl"))]
    chunks = [c for c in chunks if c.get("type") != "heartbeat"]
    t0 = chunks[0]["start_event_ms"]
    events = []
    for c in chunks:
        c.pop("arrival_seq", None)
        end = c["start_event_ms"] + len(c["samples"]) * 10
        events.append((end, 0, "CI.CLC..HHZ", c))
        if c["start_event_ms"] - t0 < a.quiet_after_ms:
            q = dict(c, seed_id="CI.QUIET..HHZ")
            events.append((end, 1, "CI.QUIET..HHZ", q))
    last = max(e[0] for e in events)
    for s in range(t0 // 1000, last // 1000 + 61):  # sonda 60 s daha heartbeat: watermark ilerlesin
        events.append((s * 1000, 2, None, {"type": "heartbeat", "event_ms": s * 1000}))
    events.sort(key=lambda e: (e[0], e[1]))
    n = 0
    for send_ms, kind, key, v in events:
        if key is None:
            for part in range(PARTS):
                p.produce(a.topic, value=json.dumps(v).encode(), timestamp=v["event_ms"], partition=part)
                n += 1
        else:
            p.produce(a.topic, key=key.encode(), value=json.dumps(v).encode(), timestamp=v["start_event_ms"])
            n += 1
        p.poll(0)
    p.flush(30)
    print(f"{n} mesaj yazıldı -> {a.topic}")


if __name__ == "__main__":
    main()

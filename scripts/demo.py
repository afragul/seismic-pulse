"""Canlı demo: M7.1 (2019-07-06 03:19:53 UTC) gerçek hızda oynatılır; tetikler, aday, uyarı ve katalog eşleşmesi
geldikçe ekrana yazılır, sonunda aynı koşu Hive'da sorgulanır. Toplam yaklaşık 6-7 dakika (ilk ~3 dakikası Spark ısınması).

  python scripts/demo.py                      # canlı demo (Docker açık olmalı)
  python scripts/demo.py --replay-log X.txt   # B planı: kaydedilmiş bir demonun çıktısını aynı tempoda gösterir

Her demo kendi run_id'si (demo-<gün>-<saat>) ve kendi Kafka topic'leriyle koşar; var olan sonuçlara dokunmaz.
İşi yapan aynı job'lardır (jobs/uc1_job.py, jobs/uc2_job.py); bu dosya yalnız başlatır ve izler.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path[:0] = [ROOT, os.path.join(ROOT, "seismohelpers", "python")]
import seismohelpers as sh  # noqa: E402

EVENT_ID, START, ALIGN = "38457511", "2019-07-06T03:15:00Z", "2019-07-06T03:17:24Z"
REALTIME_END, END = "2019-07-06T03:20:54Z", "2019-07-06T03:36:00Z"  # katalog M7.1'i 03:28:48'de yayımlar
# Gerçek hız bitince kalan dakikalar tek seferde değil, bu hızla gönderilir: watermark ancak sonraki batch'te ilerler,
# hepsi tek batch'e düşerse saat katalog yayınına ulaşmaz ve eşleşme görünmez.
FAST_SPEED = 20
LATENESS_MS, WARMUP_S = 1000, 25
LOG_DIR = os.path.join(ROOT, "export", "demo")
TTY = sys.stdout.isatty()
COLORS = {"dim": "2", "bold": "1", "red": "1;97;41", "green": "1;32", "yellow": "1;33", "cyan": "1;36"}


def iso_ms(s: str) -> int:
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


class Screen:
    """Ekrana yazar ve B planı için satırları zamanıyla dosyaya kaydeder."""

    def __init__(self, path=None):
        self.f, self.t0, self.countdown = open(path, "w") if path else None, time.time(), False

    def line(self, text="", color=None):
        if self.countdown and TTY:
            print("\r\033[K", end="")
        self.countdown = False
        print(f"\033[{COLORS[color]}m{text}\033[0m" if color and TTY else text, flush=True)
        if self.f:
            self.f.write(json.dumps([round(time.time() - self.t0, 1), text, color], ensure_ascii=False) + "\n")
            self.f.flush()

    def count(self, text):
        if TTY:
            print(f"\r\033[K{text}", end="", flush=True)
            self.countdown = True


def replay(path):
    s, last = Screen(), 0.0
    s.line(f"KAYIT: {os.path.basename(path)} (canlı değil, daha önce kaydedilmiş demo)", "yellow")
    for t, text, color in map(json.loads, open(path)):
        time.sleep(min(t - last, 4.0))  # uzun beklemeler (ısınma) kısaltılır
        last = t
        s.line(text, color)


def compose(*args, **kw):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True, **kw)


def preflight():
    up = set(compose("ps", "--services", "--status", "running").stdout.split())
    missing = {"kafka", "namenode", "datanode", "metastore", "hiveserver2", "spark"} - up
    if missing:
        sys.exit(f"Çalışmayan servis: {', '.join(sorted(missing))}. Önce Docker Desktop'ı kontrol et.")
    if "SparkSubmit" in compose("exec", "-T", "spark", "ps", "aux").stdout:
        sys.exit("Spark'ta başka bir job çalışıyor; bitmeden demo başlatma (ikisi de yavaşlar).")


def topic(action, name, parts=1):
    extra = ["--partitions", str(parts), "--replication-factor", "1"] if action == "--create" else []
    r = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
                action, "--topic", name, *extra)
    if r.returncode:
        sys.exit(f"Kafka topic hatası ({name}): {(r.stderr or r.stdout)[-300:]}")


def quake():
    """Son katalog sürümü; yalnız ekrandaki açıklama ve Los Angeles süresi için (job'lar bunu görmez)."""
    with open(os.path.join(ROOT, "data", "catalog_feed.csv")) as f:
        ev = [r for r in csv.DictReader(f) if r["event_id"] == EVENT_ID][-1]
    with open(os.path.join(ROOT, "data", "cities.csv")) as f:
        la = next(c for c in csv.DictReader(f) if c["city"] == "Los Angeles")
    d = math.hypot(sh.distance_km(float(ev["lat"]), float(ev["lon"]), float(la["lat"]), float(la["lon"])),
                   float(ev["depth_km"]))
    origin = iso_ms(ev["origin_time"])
    return origin, float(ev["magnitude"]), origin + d / 3.5 * 1000


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--replay-log", help="B planı: export/demo/ altındaki bir kaydı göster")
    a = ap.parse_args()
    if a.replay_log:
        return replay(a.replay_log)

    from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition
    preflight()
    run = datetime.now().strftime("demo-%d-%H%M")
    wf, tr, ca = f"seis.demo.wf.{run}", f"seis.demo.trig.{run}", f"seis.demo.cand.{run}"
    topic("--create", wf, 12)
    topic("--create", tr)
    topic("--create", ca)
    os.makedirs(LOG_DIR, exist_ok=True)
    scr = Screen(os.path.join(LOG_DIR, f"{run}.txt"))
    origin, mag, s_la = quake()
    wall_zero = int(time.time() * 1000) + WARMUP_S * 1000
    offset = wall_zero - iso_ms(ALIGN)

    scr.line(f"SEISMIC PULSE - canlı demo   run_id = {run}", "bold")
    scr.line("Dalga formu -> Kafka -> UC1 (tetik) -> Kafka -> UC2/UC4 (aday, uyarı) -> HDFS -> Hive")
    scr.line("5 istasyon, 6 Temmuz 2019, gerçek hız (--speed 1). Spark ısınıyor...", "dim")

    logs = [open(os.path.join(LOG_DIR, f"{run}-{n}.log"), "w") for n in ("producer", "uc1", "uc2")]
    prod_code = ("import json, sys; sys.path.insert(0, 'producers'); import waveform_producer as wp\n"
                 "wp.TOPIC = sys.argv[1]\n"
                 "for args in json.loads(sys.argv[2]):\n"
                 "    sys.argv = ['waveform_producer.py'] + args; wp.main()\n")
    log = ["--stations", "dev", "--log", os.path.join(LOG_DIR, "replay_log.jsonl")]
    plays = [["--start", START, "--align-at", ALIGN, "--end", REALTIME_END, "--speed", "1",
              "--wall-zero", str(wall_zero), *log],
             ["--start", REALTIME_END, "--end", END, "--speed", str(FAST_SPEED), *log]]
    common = ["--mode", "live", "--run-id", run, "--triggers-topic", tr, "--interval", "1 seconds",
              "--stop-when-idle", "3", "--replay-speed", "1", "--replay-offset-ms", str(offset)]

    def popen(cmd, log, **env):
        return subprocess.Popen(cmd, cwd=ROOT, stdout=log, stderr=log, env={**os.environ, **env})

    procs = [
        popen([sys.executable, "-c", prod_code, wf, json.dumps(plays)], logs[0]),
        popen(["bash", "scripts/submit.sh", "jobs/uc1_job.py", *common, "--topic", wf, "--lateness-ms",
               str(LATENESS_MS), "--watermark-delay-s", "3"], logs[1], DRIVER_MEM="1g", PAR="2"),
        popen(["bash", "scripts/submit.sh", "jobs/uc2_job.py", *common, "--candidates-topic", ca, "--model",
               "eew_magnitude:v1", "--catalog-start", START, "--end", "2019-07-06T03:40:00Z", "--max-offsets",
               "500000", "--lateness-ms", str(LATENESS_MS)], logs[2], DRIVER_MEM="1g", PAR="1"),
    ]
    ok = False
    try:
        ok = watch(scr, procs, Consumer, TopicPartition, OFFSET_BEGINNING, tr, ca, offset, origin, mag, s_la)
        hive(scr, run)
        if ok:
            scr.line(f"\nDemo bitti. Kayıt (B planı): export/demo/{run}.txt", "green")
    except KeyboardInterrupt:
        scr.line("\nDemo durduruldu.", "yellow")
    finally:
        try:
            for p in procs:  # job'lar veri bitince kendileri durur
                p.wait(timeout=90 if ok else 1)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            compose("exec", "-T", "spark", "pkill", "-f", "--", f"--run-id {run}")  # yalnız bu demonun job'ları
            for p in procs:
                p.terminate()
        for t in (wf, tr, ca):
            topic("--delete", t)
    sys.exit(0 if ok else 1)


def watch(scr, procs, Consumer, TopicPartition, BEGIN, tr, ca, offset, origin, mag, s_la) -> bool:
    """İki türetilmiş topic'i dinler. True: M7.1 adayı katalogla eşleşti."""
    con = Consumer({"bootstrap.servers": "localhost:9092", "group.id": f"{tr}-ekran", "enable.auto.commit": False})
    con.assign([TopicPartition(tr, 0, BEGIN), TopicPartition(ca, 0, BEGIN)])
    main_id, shook, before, after, others = None, False, 0, 0, set()
    ev_s = lambda ms: (ms - origin) / 1000  # noqa: E731
    clock = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%H:%M:%S")  # noqa: E731
    deadline = time.time() + 480
    try:
        while time.time() < deadline:
            now = time.time() * 1000 - offset  # 2019 zaman çizgisinde "şimdi"
            if not shook and now >= origin:
                shook = True
                scr.line(f"\n*** {clock(origin)} UTC  M{mag:g} DEPREM BAŞLADI (program bunu henüz bilmiyor) ***", "red")
            if not shook:
                scr.count(f"  2019 saati {clock(now)} UTC   depreme {-ev_s(now):4.0f} s   (önceki tetik: {before})")
            if any(p.poll() not in (None, 0) for p in procs):
                scr.line("Bir job hata verdi; ayrıntı export/demo/ altındaki .log dosyalarında.", "yellow")
                return False
            m = con.poll(0.3)
            if m is None or m.error():
                continue
            v = json.loads(m.value())
            now = time.time() * 1000 - offset
            seen = f"[deprem +{ev_s(now):3.0f} s]"
            if m.topic() == tr:
                if v["type"] != "trigger" or v["kind"] != "TRIGGER_ON":
                    continue
                t = ev_s(v["trigger_event_ms"])
                if t < 0:
                    before += 1
                elif t <= 20:
                    scr.line(f"{seen} TETİK    {v['seed_id'].split('.')[1]:5s} sarsıntı depremden {t:4.1f} s sonra ulaştı", "cyan")
                else:
                    after += 1
                continue
            cid = v.get("candidate_id") or v.get("entity_id")
            first = v.get("first_trigger_event_ms", v.get("event_ms"))
            if main_id is None and first is not None and 0 <= ev_s(first) <= 10:
                main_id = cid
            if cid != main_id:
                others.add(cid)
                continue
            st = v["state"]
            if st == "UC4_ALERT":
                left = (s_la - now) / 1000
                scr.line(f"{seen} UYARI    ilk 3 saniyeden tahmin M{v['prediction']:.1f}  "
                         f"{'ALARM (eşik M4,0)' if v['alerted'] else 'alarm yok'}", "red")
                scr.line(f"             Los Angeles'a güçlü (S) dalga " +
                         (f"{left:.0f} s sonra varacak" if left > 0 else f"{-left:.0f} s önce vardı"), "yellow")
            elif st in ("MATCHED", "REVISED"):
                scr.line(f"{seen} KATALOG  {st}: aday resmi kayıtla eşleşti, olay {v['catalog_event_id']} "
                         f"(sürüm {v['catalog_version']})", "green")
                scr.line(f"             Bu arada {after} artçı tetiği ve {len(others)} başka aday daha geldi")
                return True
            else:
                scr.line(f"{seen} ADAY     {st:18s} {len(v['stations'])} istasyon: "
                         + ", ".join(s.split(".")[1] for s in v["stations"]), "bold")
                if st == "PENDING_VALIDATION":
                    scr.line(f"             Resmi katalog depremi 9 dakika sonra yayımlıyor; oraya kadar {FAST_SPEED} kat hızlı oynatılıyor", "dim")
        scr.line("Süre doldu, eşleşme gelmedi.", "yellow")
        return False
    finally:
        con.close()


def hive(scr, run):
    for title, q in [
        ("Tetikler", f"SELECT split(seed_id,'\\\\.')[1] AS station, count(*) AS triggers FROM triggers_avro "
                     f"WHERE run_id='{run}' AND dt='2019-07-06' AND kind='TRIGGER_ON' GROUP BY split(seed_id,'\\\\.')[1]"),
        ("Aday durumları", f"SELECT state, count(*) AS n FROM candidates_avro WHERE run_id='{run}' AND dt='2019-07-06' "
                           f"GROUP BY state"),
        ("Uyarılar", f"SELECT entity_id, round(prediction,2) AS magnitude, alerted, "
                     f"emitted_wall_ms-third_chunk_arrival_wall_ms AS latency_ms FROM predictions_avro "
                     f"WHERE run_id='{run}' AND dt='2019-07-06' AND alerted AND event_ms>={iso_ms('2019-07-06T03:19:53Z')}"),
    ]:
        scr.line(f"\nHIVE - {title}", "bold")
        scr.line(f"hive> {q};", "dim")
        r = subprocess.run(["bash", "scripts/hive.sh", "sql", q], cwd=ROOT, capture_output=True, text=True)
        scr.line(r.stdout.strip() or "(sonuç gelmedi: " + r.stderr.strip()[-200:] + ")")


if __name__ == "__main__":
    main()

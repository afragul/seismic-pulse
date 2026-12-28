"""UC4 --speed 1 EEW gecikme, lead-time, blind-zone ve L=1s/5s bütçe koşusu."""
from __future__ import annotations

import argparse
import glob
import json
import os
import subprocess
import sys
import time
from datetime import datetime

import fastavro

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
from scorer.scorer import final_catalog, load, stations, uc2

STOP_IDLE = 3  # jobs/common.py await_query 10 s'de bir yoklar: 30 s veri gelmezse job durur
LOG_DIR = "export/eew-logs"  # Spark stderr dosyaları (koşu başına uc1/uc2)
EXPORT = "export/eew"  # --export ile değişir; yalnız bu klasör yenilenir, export/ altındaki diğer sonuçlara dokunulmaz

# align_at (gerçek hızın başladığı an) depremden ~150 s öncedir: Spark açılıp ilk yavaş batch'lerini deprem
# gelmeden bitirsin. Daha kısa tutulursa gecikme değil Spark'ın açılış süresi ölçülür (eew2-* koşularındaki hata).
SCENARIOS = [
    # (run_id, etiket, start, align_at, end, cat_start, cat_end, lateness_ms, score_start, score_end)
    ("eew4-m64-l5", "M6.4 L=5s", "2019-07-04T17:30:00Z", "2019-07-04T17:31:20Z", "2019-07-04T17:34:50Z",
     "2019-07-04T17:30:00Z", "2019-07-04T17:40:00Z", 5000, "2019-07-04T17:33:00Z", "2019-07-04T17:35:00Z"),
    ("eew4-m64-l1", "M6.4 L=1s", "2019-07-04T17:30:00Z", "2019-07-04T17:31:20Z", "2019-07-04T17:34:50Z",
     "2019-07-04T17:30:00Z", "2019-07-04T17:40:00Z", 1000, "2019-07-04T17:33:00Z", "2019-07-04T17:35:00Z"),
    ("eew4-m71-l5", "M7.1 L=5s", "2019-07-06T03:15:00Z", "2019-07-06T03:17:24Z", "2019-07-06T03:20:54Z",
     "2019-07-06T03:15:00Z", "2019-07-06T03:25:00Z", 5000, "2019-07-06T03:19:00Z", "2019-07-06T03:21:00Z"),
    ("eew4-m71-l1", "M7.1 L=1s", "2019-07-06T03:15:00Z", "2019-07-06T03:17:24Z", "2019-07-06T03:20:54Z",
     "2019-07-06T03:15:00Z", "2019-07-06T03:25:00Z", 1000, "2019-07-06T03:19:00Z", "2019-07-06T03:21:00Z"),
    # Ödevin iki 60 dakikalık penceresi (M6.4 17:00-18:00, M7.1 02:45-03:45), tamamı gerçek hızda.
    # Oynatma pencereden 3 dk önce başlar, skor yalnız 60 dakikanın içinden alınır: Spark'ın ~2 dk'lık açılışı
    # ölçüme karışmaz. Gecikmeler o saatteki tüm tahminlerden (öncü ve artçılar dahil) gelir: medyan ve p95.
    # Gecikme makineye bağlı olduğundan aynı depremin L=5s ve L=1s koşuları aynı makinede koşulmalı.
    ("eew5-m64-l5", "M6.4 60 dk L=5s", "2019-07-04T16:57:00Z", "2019-07-04T16:57:00Z", "2019-07-04T18:00:00Z",
     "2019-07-04T16:57:00Z", "2019-07-04T18:10:00Z", 5000, "2019-07-04T17:00:00Z", "2019-07-04T18:00:00Z"),
    ("eew5-m64-l1", "M6.4 60 dk L=1s", "2019-07-04T16:57:00Z", "2019-07-04T16:57:00Z", "2019-07-04T18:00:00Z",
     "2019-07-04T16:57:00Z", "2019-07-04T18:10:00Z", 1000, "2019-07-04T17:00:00Z", "2019-07-04T18:00:00Z"),
    ("eew5-m71-l5", "M7.1 60 dk L=5s", "2019-07-06T02:42:00Z", "2019-07-06T02:42:00Z", "2019-07-06T03:45:00Z",
     "2019-07-06T02:42:00Z", "2019-07-06T03:55:00Z", 5000, "2019-07-06T02:45:00Z", "2019-07-06T03:45:00Z"),
    ("eew5-m71-l1", "M7.1 60 dk L=1s", "2019-07-06T02:42:00Z", "2019-07-06T02:42:00Z", "2019-07-06T03:45:00Z",
     "2019-07-06T02:42:00Z", "2019-07-06T03:55:00Z", 1000, "2019-07-06T02:45:00Z", "2019-07-06T03:45:00Z"),
]


def iso_ms(s: str) -> int:
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def run_cmd(cmd, **kw):
    return subprocess.run(cmd, cwd=ROOT, check=True, **kw)


KAFKA_TOPICS = ["docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server", "localhost:9092"]


def topic_exists(topic: str) -> bool:
    r = subprocess.run(KAFKA_TOPICS + ["--list"], cwd=ROOT, capture_output=True, text=True)
    return topic in r.stdout.split()


def wait_topic(topic: str, present: bool, timeout_s: int = 60):
    for _ in range(timeout_s):
        if topic_exists(topic) == present:
            return
        time.sleep(1)
    raise SystemExit(f"Kafka topic {topic} {'oluşturulamadı' if present else 'silinemedi'} ({timeout_s} s)")


def kafka_topic(action: str, topic: str, parts: int = 12):
    """Silme asenkron: hemen ardından create 'marked for deletion' ile sessizce başarısız olabiliyordu ve UC2,
    tetik topic'i olmadığı için açılışta kapanıyordu. Artık her adım topic listesinden doğrulanır."""
    if action == "create":
        subprocess.run(KAFKA_TOPICS + ["--create", "--if-not-exists", "--topic", topic,
                                       "--partitions", str(parts), "--replication-factor", "1"],
                       cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        wait_topic(topic, present=True)
    elif action == "delete":
        if topic_exists(topic):
            subprocess.run(KAFKA_TOPICS + ["--delete", "--topic", topic],
                           cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            wait_topic(topic, present=False)


def run_scenario(sc, stop_idle: int):
    run_id, label, start, align_at, end, cat_start, cat_end, lat_ms, _, _ = sc
    wf_topic = f"seis.eew.wf.{run_id}"
    tr_topic = f"seis.eew.trig.{run_id}"
    kafka_topic("delete", wf_topic)
    kafka_topic("delete", tr_topic)
    kafka_topic("create", wf_topic, 12)
    kafka_topic("create", tr_topic, 1)

    wall_zero = int(time.time() * 1000) + 25_000
    offset_ms = wall_zero - iso_ms(align_at)
    print(f"\n=== [{label}] run_id={run_id} | L={lat_ms}ms | offset={offset_ms} | stop_idle={stop_idle} ===", flush=True)

    prod_code = (
        "import sys; sys.path.insert(0, 'producers'); "
        "import waveform_producer as wp; "
        "wp.TOPIC = sys.argv[1]; "
        "sys.argv = ['waveform_producer.py'] + sys.argv[2:]; "
        "wp.main()"
    )
    prod = subprocess.Popen(
        [sys.executable, "-c", prod_code, wf_topic,
         "--stations", "dev", "--start", start, "--align-at", align_at, "--end", end,
         "--speed", "1", "--wall-zero", str(wall_zero)],
        cwd=ROOT,
    )
    time.sleep(2.0)

    # Spark'ın stderr'i dosyaya yazılır: PIPE'a yazıp koşu bitene kadar okumazsak ~64 KB'ta tampon dolar ve
    # Spark log yazarken bloklanır (bir saatlik koşuda gerçek risk).
    os.makedirs(LOG_DIR, exist_ok=True)
    err1_path, err2_path = (os.path.join(LOG_DIR, f"{run_id}-{j}.err") for j in ("uc1", "uc2"))
    err1_f, err2_f = open(err1_path, "w"), open(err2_path, "w")
    env_uc1 = {**os.environ, "DRIVER_MEM": "1g", "PAR": "2"}
    env_uc2 = {**os.environ, "DRIVER_MEM": "1g", "PAR": "1"}
    uc1 = subprocess.Popen(
        ["bash", "scripts/submit.sh", "jobs/uc1_job.py",
         "--mode", "live", "--run-id", run_id,
         "--topic", wf_topic, "--triggers-topic", tr_topic,
         "--lateness-ms", str(lat_ms), "--watermark-delay-s", "3",
         "--interval", "1 seconds", "--stop-when-idle", str(stop_idle),
         "--replay-speed", "1", "--replay-offset-ms", str(offset_ms)],
        cwd=ROOT, env=env_uc1, stdout=subprocess.DEVNULL, stderr=err1_f,
    )
    uc2_p = subprocess.Popen(
        ["bash", "scripts/submit.sh", "jobs/uc2_job.py",
         "--mode", "live", "--run-id", run_id,
         "--triggers-topic", tr_topic, "--candidates-topic", "none",
         "--model", "eew_magnitude:v1",
         "--catalog-start", cat_start, "--end", cat_end, "--max-offsets", "500000",
         "--lateness-ms", str(lat_ms),  # UC2 kullanmaz; experiment_runs satırı UC1 ile aynı L'yi göstersin
         "--interval", "1 seconds", "--stop-when-idle", str(stop_idle + 1),
         "--replay-speed", "1", "--replay-offset-ms", str(offset_ms)],
        cwd=ROOT, env=env_uc2, stdout=subprocess.DEVNULL, stderr=err2_f,
    )

    assert prod.wait() == 0, f"producer hata ({run_id})"
    print(f"  producer tamam ({run_id}), Spark kapanışı bekleniyor...", flush=True)
    uc1.wait()
    uc2_p.wait()
    err1_f.close()
    err2_f.close()
    for name, proc, path in (("uc1", uc1, err1_path), ("uc2", uc2_p, err2_path)):
        if proc.returncode != 0:
            with open(path) as f:
                print(f.read()[-1500:], file=sys.stderr)
            raise SystemExit(f"{name} hata ({run_id}), log: {path}")

    kafka_topic("delete", wf_topic)
    kafka_topic("delete", tr_topic)
    print(f"  tamamlandı: {run_id}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="", help="yalnızca bu alt dizeyi içeren run_id'leri çalıştır (ör. eew5-m71)")
    ap.add_argument("--export", default=EXPORT, help="HDFS'in kopyalanacağı klasör (silinip yeniden yazılır)")
    a = ap.parse_args()
    if not a.only:
        raise SystemExit("--only ver (ör. eew5-m64): tüm senaryolar birlikte ~5 saat sürer")
    exp = os.path.normpath(a.export)
    if os.path.dirname(exp) != "export":  # klasör silinip yeniden yazılır: export/'in kendisi ya da dışı olamaz
        raise SystemExit(f"--export export/<ad> biçiminde olmalı (verilen: {a.export})")

    stop_idle = STOP_IDLE
    to_run = [sc for sc in SCENARIOS if not a.only or a.only in sc[0]]
    for sc in to_run:
        run_scenario(sc, stop_idle)

    print("\n=== HDFS -> export ===", flush=True)
    run_cmd(["docker", "compose", "exec", "-T", "namenode", "bash", "-c",
             "rm -rf /tmp/exp && hdfs dfs -get /seismic /tmp/exp"])
    run_cmd(["bash", "-c", f"rm -rf {a.export} && mkdir -p {a.export} && docker compose cp namenode:/tmp/exp/. {a.export}"])

    cat = final_catalog("data")
    sta = stations("data")
    print("\n=== SENARYO ÖZETİ: GECİKME BÜTÇESİ, LEAD TIME & BLIND ZONE ===")
    for sc in to_run:
        run_id, label, *_, s0, s1 = sc
        out = subprocess.check_output(
            [sys.executable, "scorer/scorer.py", "--export", a.export, "--assets", "data",
             "--run-id", run_id, "--uc", "4", "--start", s0, "--end", s1],
            cwd=ROOT, text=True,
        )
        res = json.loads(out)
        v1 = res.get("uc4", {}).get("v1", {})
        runs = load(a.export, "experiment_runs", run_id)
        offset = runs[0].get("replay_offset_ms") if runs else None
        _, _, matches = uc2(a.export, "data", run_id, iso_ms(s0), iso_ms(s1), cat, sta)

        big_info = {}
        for f in glob.glob(f"{a.export}/**/predictions_avro/**/*.avro", recursive=True):
            if "model_name=eew_magnitude" not in f:
                continue
            with open(f, "rb") as fh:
                for r in fastavro.reader(fh):
                    if r.get("run_id") == run_id:
                        eid = matches.get(r["entity_id"])
                        if eid and cat[eid]["magnitude"] >= 6.0:
                            ev = cat[eid]
                            t_origin = ev["origin_ms"]
                            t_first = r["event_ms"]
                            t_arr = r["third_chunk_arrival_wall_ms"] - offset if offset else None
                            t_rdy = r["ready_wall_ms"] - offset if offset else None
                            t_emit = r["emitted_wall_ms"] - offset if offset else None
                            big_info[eid] = {
                                "actual": ev["magnitude"],
                                "predicted": round(r["prediction"], 2),
                                "error": round(r["prediction"] - ev["magnitude"], 2),
                                "alerted": r["alerted"],
                                "first_trig_after_origin_s": round((t_first - t_origin) / 1000, 2),
                                "third_chunk_arr_after_origin_s": round((t_arr - t_origin) / 1000, 2) if t_arr else None,
                                "ready_after_origin_s": round((t_rdy - t_origin) / 1000, 2) if t_rdy else None,
                                "alert_after_origin_s": round((t_emit - t_origin) / 1000, 2) if t_emit else None,
                            }

        if not a.only or a.only in run_id:
            print(f"\n--- {label} ({run_id}) ---")
            print(json.dumps(res, indent=1))

        sc_lat = v1.get("scoring_latency_ms", {})
        e2e_lat = v1.get("end_to_end_latency_ms", {})
        print(f"\n[{label} | {run_id}] scoring med={sc_lat.get('median')} p95={sc_lat.get('p95')} ms | "
              f"e2e med={e2e_lat.get('median')} p95={e2e_lat.get('p95')} ms | budget={json.dumps(big_info)}")
        for ev_k, cities in v1.get("lead_time_s", {}).items():
            bz = [c for c, t in cities.items() if t <= 0]
            print(f"  {ev_k}: {cities}")
            print(f"  Blind zone (lead<=0s): {bz}")

    run_cmd(["bash", "scripts/hive.sh", "repair"])  # yavaş (tablo başına bir beeline): sonuçlardan sonra


if __name__ == "__main__":
    main()

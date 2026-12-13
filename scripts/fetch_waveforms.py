"""miniSEED dosyalarını S3'ten paralel indirir (producer'ın önbelleğine: .cache/waveforms/).

Neden: s3://scedc-pds us-west-2'de; Türkiye'den tek bağlantı ~15 KB/s. Hız bağlantı başına
sınırlı olduğundan her dosyayı byte aralıklarına bölüp çok sayıda bağlantıyla indiriyoruz.

  python scripts/fetch_waveforms.py --stations dev --days 2019-07-06
  python scripts/fetch_waveforms.py --stations all                     # 14 günün hepsi
  python scripts/fetch_waveforms.py --stations all --days 2019-07-04,2019-07-06 --workers 64

macOS python.org Python'da SSL hatası alırsan: export SSL_CERT_FILE=$(python -m certifi)
"""
import argparse
import csv
import os
import ssl
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
S3 = "https://scedc-pds.s3.us-west-2.amazonaws.com"
PART = 1 << 20  # 1 MiB'lık parçalar

try:
    import certifi
    CTX = ssl.create_default_context(cafile=certifi.where())
except ImportError:
    CTX = ssl.create_default_context()

lock = threading.Lock()
done_bytes = 0


def head_size(url):
    req = urllib.request.Request(url, method="HEAD")
    with urllib.request.urlopen(req, timeout=60, context=CTX) as r:
        return int(r.headers["Content-Length"])


def get_range(url, a, b, tries=8):
    global done_bytes
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"Range": f"bytes={a}-{b}"})
            with urllib.request.urlopen(req, timeout=120, context=CTX) as r:
                data = r.read()
            if len(data) != b - a + 1:
                raise IOError(f"kısa parça {len(data)} != {b - a + 1}")
            with lock:
                done_bytes += len(data)
            return data
        except Exception as e:  # noqa: BLE001
            if k == tries - 1:
                raise
            time.sleep(2 * (k + 1))
            print(f"  tekrar ({k + 1}) {os.path.basename(url)} {a}: {e}", file=sys.stderr)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stations", default="dev", help="dev | all | virgülle istasyon kodları")
    ap.add_argument("--days", help="virgülle YYYY-MM-DD (varsayılan: manifest'teki 14 gün)")
    ap.add_argument("--workers", type=int, default=48, help="eşzamanlı bağlantı")
    ap.add_argument("--cache", default=os.path.join(ROOT, ".cache", "waveforms"))
    a = ap.parse_args()

    st = {r["seed_id"]: r for r in csv.DictReader(open(os.path.join(ROOT, "data", "stations.csv")))}
    if a.stations == "dev":
        keep = {k for k, r in st.items() if r["dev_tier"] == "yes"}
    elif a.stations == "all":
        keep = set(st)
    else:
        codes = set(a.stations.split(","))
        keep = {k for k, r in st.items() if r["station"] in codes}
    days = set(a.days.split(",")) if a.days else None
    rows = [r for r in csv.DictReader(open(os.path.join(ROOT, "data", "manifest.csv")))
            if r["seed_id"] in keep and (days is None or r["date"] in days) and r["status"] != "missing"]
    os.makedirs(a.cache, exist_ok=True)
    todo = [r for r in rows if not os.path.exists(os.path.join(a.cache, os.path.basename(r["s3_key"])))]
    print(f"{len(rows)} dosya seçildi, {len(rows) - len(todo)} tanesi zaten önbellekte, {len(todo)} indirilecek")
    if not todo:
        return

    with ThreadPoolExecutor(a.workers) as pool:
        sizes = dict(zip([r["s3_key"] for r in todo],
                         pool.map(lambda r: head_size(f"{S3}/{r['s3_key']}"), todo)))
        total = sum(sizes.values())
        print(f"toplam {total / 1e6:.0f} MB")
        t0 = time.time()
        jobs = {}
        for key, size in sizes.items():
            url = f"{S3}/{key}"
            for off in range(0, size, PART):
                jobs[pool.submit(get_range, url, off, min(off + PART, size) - 1)] = (key, off)
        parts = {k: {} for k in sizes}
        last = 0
        for f in as_completed(jobs):
            key, off = jobs[f]
            parts[key][off] = f.result()
            if len(parts[key]) * PART >= sizes[key] and sum(map(len, parts[key].values())) == sizes[key]:
                path = os.path.join(a.cache, os.path.basename(key))
                with open(path + ".part", "wb") as fh:
                    for o in sorted(parts[key]):
                        fh.write(parts[key][o])
                os.replace(path + ".part", path)
                parts[key] = {}
            if time.time() - last > 15:
                last = time.time()
                el = last - t0
                rate = done_bytes / el if el else 0
                eta = (total - done_bytes) / rate / 60 if rate else float("nan")
                print(f"  {done_bytes / 1e6:.0f}/{total / 1e6:.0f} MB  {rate / 1e3:.0f} KB/s  kalan ~{eta:.0f} dk",
                      flush=True)
    print(f"bitti: {total / 1e6:.0f} MB, {(time.time() - t0) / 60:.1f} dk")


if __name__ == "__main__":
    main()

"""Cocokkan output stream_truck_events dengan jadwal producer (kunci jawaban), per truk per window 5 menit.

Spark cuma menjamin satu arah: event yang telat < 10 menit (watermark) PASTI dihitung. Event yang lebih telat
BOLEH dibuang, tergantung kapan micro-batch-nya jalan. Jadi untuk tiap window yang sudah ditulis:
  jumlah event tanpa yang telat banyak  <=  pings  <=  jumlah event termasuk yang telat banyak
Batas bawah membuktikan event telat sedikit masuk semua, batas atas membuktikan dobel tidak terhitung.
Window yang belum ditulis harus berujung setelah watermark terakhir (event_ts terbaru − 10 menit).

  MSYS_NO_PATHCONV=1 docker compose --profile spark run --rm spark /opt/spark/bin/spark-submit \\
    /opt/spark-jobs/check_stream.py --day 2026-12-21 --start 05:00 --end 07:00
"""
import argparse
import collections
import datetime as dt
import sys

from pyspark.sql import functions as F

from streaming.events import build_schedule
from telemetry_clean import get_spark

ap = argparse.ArgumentParser()
ap.add_argument("--day", required=True)
ap.add_argument("--start", default="05:00")
ap.add_argument("--end", default="07:00")
ap.add_argument("--out", default="/opt/data/streaming/truck_window_5m")
a = ap.parse_args()

schedule, stats = build_schedule(dt.date.fromisoformat(a.day), dt.time.fromisoformat(a.start),
                                 dt.time.fromisoformat(a.end))
late_big = set(stats.late_big_ids)
unique = {ev["event_id"]: ev for _, ev in schedule}          # dobel cuma dihitung sekali
exp_all, exp_ok = collections.Counter(), collections.Counter()
for eid, ev in unique.items():
    ts = dt.datetime.fromisoformat(ev["event_ts"])
    w = ts.replace(minute=ts.minute - ts.minute % 5, second=0)
    exp_all[(ev["truck_id"], w)] += 1
    if eid not in late_big:
        exp_ok[(ev["truck_id"], w)] += 1
watermark = max(dt.datetime.fromisoformat(ev["event_ts"]) for ev in unique.values()) - dt.timedelta(minutes=10)

spark = get_spark("check_stream")
found = {(r.truck_id, r.window_start): r.pings
         for r in spark.read.parquet(a.out).filter(F.col("dt") == a.day).collect()}
spark.stop()

extra = [k for k in found if k not in exp_all]
too_few = [k for k, n in found.items() if k in exp_ok and n < exp_ok[k]]
too_many = [k for k, n in found.items() if k in exp_all and n > exp_all[k]]
missing = [k for k in exp_all if k not in found]
missing_bad = [k for k in missing if k[1] + dt.timedelta(minutes=5) <= watermark]
dropped = sum(exp_all[k] - n for k, n in found.items() if k in exp_all)
big_in_found = sum(1 for eid in late_big
                   for ev in [unique[eid]] for ts in [dt.datetime.fromisoformat(ev["event_ts"])]
                   if (ev["truck_id"], ts.replace(minute=ts.minute - ts.minute % 5, second=0)) in found)

print(f"\nKunci jawaban: {stats.as_dict()}")
print(f"Window (truk × 5 menit): diharapkan {len(exp_all)}, ditulis {len(found)}, "
      f"belum ditulis {len(missing)} (semua setelah watermark akhir {watermark:%H:%M}: {not missing_bad})")
print(f"Window lebih sedikit dari batas bawah (event telat sedikit hilang): {len(too_few)}")
print(f"Window lebih banyak dari batas atas (dobel ikut terhitung)       : {len(too_many)}")
print(f"Window yang tidak ada di jadwal                                   : {len(extra)}")
print(f"Event telat banyak di window yang sudah ditulis: {big_in_found}, dibuang watermark: {dropped}, "
      f"lolos: {big_in_found - dropped}")
for name, ks in (("kurang", too_few), ("lebih", too_many), ("ekstra", extra), ("hilang", missing_bad)):
    for k in ks[:3]:
        print(f"  contoh {name}: {k} ditemukan {found.get(k)}, batas {exp_ok.get(k)}..{exp_all.get(k)}")
ok = not (too_few or too_many or extra or missing_bad)
print("CEK LOLOS" if ok else "CEK GAGAL")
sys.exit(0 if ok else 1)

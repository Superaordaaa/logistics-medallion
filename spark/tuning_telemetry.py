"""Fase 5a, tuning dasar: 4 eksperimen kecil, masing-masing diukur 3× (diselingi) setelah 1 putaran pemanasan.

  1. Partition pruning   : filter di kolom partisi dt vs di to_date(event_ts)
  2. repartition/coalesce: telemetry_daily 30 hari, tulis dengan repartition("dt") vs coalesce(1)
  3. Ukuran file         : baca 186 file kecil telemetry_daily vs 1 file hasil compact
  4. Broadcast join      : ping 30 hari × dim truk (30 baris), broadcast vs sort-merge

  MSYS_NO_PATHCONV=1 docker compose --profile spark run --rm spark \\
    /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 3g /opt/spark-jobs/tuning_telemetry.py
"""
import os
import shutil
import statistics
import time

from pyspark.sql import functions as F

from benchmark.sql import END, START
from telemetry_clean import get_spark
from telemetry_daily import build_daily, to_output

PINGS = "/opt/data/telemetry/pings"
DAILY = "/opt/data/telemetry_daily"
TMP = "/opt/data/_tuning"
RUNS = 3

spark = get_spark("tuning_telemetry")
shutil.rmtree(TMP, ignore_errors=True)
results = []


def measure(title, variants):
    """variants = {nama: fungsi tanpa argumen yang menjalankan action}. Pemanasan 1×, lalu RUNS putaran diselingi."""
    for fn in variants.values():
        fn()
    times = {name: [] for name in variants}
    for _ in range(RUNS):
        for name, fn in variants.items():
            t = time.time()
            fn()
            times[name].append(time.time() - t)
    print(f"\n== {title}")
    for name, ts in times.items():
        line = f"  {name:44} median {statistics.median(ts):6.2f} dtk  ({' / '.join(f'{x:.2f}' for x in ts)})"
        print(line)
        results.append(f"{title} | {line.strip()}")


def plan(df):
    return df._jdf.queryExecution().executedPlan().toString()


# 1. Partition pruning ------------------------------------------------------------------------------------------
pings = spark.read.parquet(PINGS)
by_dt = pings.filter(F.col("dt") == "2026-12-01")
by_ts = pings.filter(F.to_date("event_ts") == F.lit("2026-12-01").cast("date"))
print("\n[1] rencana filter dt       :", "PartitionFilters: [isnotnull(dt" in plan(by_dt) and "pruning di folder dt=" or "?")
print("[1] rencana filter event_ts :", "PartitionFilters: []" in plan(by_ts) and "tanpa pruning, semua folder dibuka" or "?")
print(f"[1] jumlah baris sama: {by_dt.count() == by_ts.count()}")
measure("1. Partition pruning (1 hari dari 186)", {
    "filter dt = '2026-12-01'": lambda: by_dt.count(),
    "filter to_date(event_ts) = '2026-12-01'": lambda: by_ts.count(),
})

# 2. repartition("dt") vs coalesce(1) ---------------------------------------------------------------------------
month = spark.read.parquet(PINGS).filter(F.col("dt").between(START, END))


def write_daily(how):
    out = to_output(build_daily(month))
    out = out.repartition("dt") if how == "repartition" else out.coalesce(1)
    out.write.mode("overwrite").partitionBy("dt").parquet(f"{TMP}/daily_{how}")


measure(f"2. telemetry_daily 30 hari ({START}..{END}) + tulis", {
    'repartition("dt")': lambda: write_daily("repartition"),
    "coalesce(1)": lambda: write_daily("coalesce"),
})

# 3. 186 file kecil vs 1 file -----------------------------------------------------------------------------------
files = [os.path.join(d, f) for d, _, fs in os.walk(DAILY) for f in fs if f.endswith(".parquet")]
size = sum(os.path.getsize(f) for f in files)
spark.read.parquet(DAILY).coalesce(1).write.mode("overwrite").parquet(f"{TMP}/daily_compact")
compact = [os.path.join(f"{TMP}/daily_compact", f) for f in os.listdir(f"{TMP}/daily_compact") if f.endswith(".parquet")]
print(f"\n[3] telemetry_daily: {len(files)} file, rata-rata {size / len(files) / 1024:.1f} KB/file. "
      f"Compact: {len(compact)} file, {os.path.getsize(compact[0]) / 1024:.0f} KB")


def km_per_type(path):
    return spark.read.parquet(path).groupBy("truck_id").agg(F.avg("km")).collect()


measure("3. Baca telemetry_daily + agregasi per truk", {
    f"{len(files)} file kecil (1 per tanggal)": lambda: km_per_type(DAILY),
    "1 file hasil compact": lambda: km_per_type(f"{TMP}/daily_compact"),
})

# 4. Broadcast join dim truk ------------------------------------------------------------------------------------
trucks = spark.read.option("header", True).csv("/opt/data/landing/2026-12-01/trucks.csv").select("truck_id", "truck_type")


def per_type(broadcast):
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10MB" if broadcast else "-1")
    df = (month.join(F.broadcast(trucks) if broadcast else trucks, "truck_id")
          .groupBy("truck_type").agg(F.count("*"), F.max("speed_kmh")))
    return df


for b in (True, False):
    p = plan(per_type(b))
    print(f"[4] broadcast={b}: {'BroadcastHashJoin' if 'BroadcastHashJoin' in p else 'SortMergeJoin' if 'SortMergeJoin' in p else '?'}")
measure("4. Ping 30 hari JOIN dim truk, agregasi per tipe truk", {
    "broadcast (dim truk dikirim ke tiap task)": lambda: per_type(True).collect(),
    "sort-merge (7,7 juta ping di-shuffle)": lambda: per_type(False).collect(),
})
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10MB")

print("\n==== RINGKASAN")
print("\n".join(results))
shutil.rmtree(TMP, ignore_errors=True)
spark.stop()

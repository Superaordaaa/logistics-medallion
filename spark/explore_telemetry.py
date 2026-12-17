"""Langkah 3 Fase 5a: baca Parquet telemetri, lihat lazy evaluation, cek jarak per truk.

  docker compose --profile spark run --rm spark spark-submit /opt/spark-jobs/explore_telemetry.py
"""
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from generator.telemetry import has_trip, truck_route

spark = (SparkSession.builder.appName("explore_telemetry")
         .config("spark.sql.session.timeZone", "UTC")   # event_ts disimpan tanpa timezone
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# 1. Baca: Spark cuma baca metadata Parquet (schema), belum baca isinya
t = time.time()
pings = spark.read.parquet("/opt/data/telemetry")
print(f"\n[1] read.parquet: {time.time() - t:.2f} detik, kolom = {pings.columns}")

# 2. Transformasi: cuma dicatat jadi rencana, belum ada data yang diproses
t = time.time()
per_truck = (pings
             .groupBy("dt", "truck_id")
             .agg((F.max("odometer_km") - F.min("odometer_km")).alias("km"),
                  (F.sum(F.col("ignition_on").cast("int")) * 10 / 3600).alias("jam_jalan"))
             .orderBy("truck_id"))
print(f"[2] groupBy + agg: {time.time() - t:.3f} detik (belum dikerjakan, baru rencana)")

print("[3] Rencana yang disusun Spark:")
per_truck.explain()

# 3. Action: baru di sini Spark beneran baca file & menghitung
t = time.time()
rows = per_truck.collect()
print(f"[4] collect(): {time.time() - t:.2f} detik, {len(rows)} baris hasil\n")

# 4. Cocokkan dengan generator: jarak harus = jarak rute (atau 0 kalau libur)
salah = 0
for r in rows:
    _, _, km = truck_route(r.truck_id)
    expected = km if has_trip(r.truck_id, r.dt) else 0.0
    ok = abs(r.km - expected) < 0.01
    salah += not ok
    if r.truck_id in ("T001", "T002", "T008") or not ok:
        print(f"  {r.dt} {r.truck_id}: {r.km:7.2f} km (harusnya {expected:5.0f}), jalan {r.jam_jalan:5.2f} jam {'OK' if ok else 'SALAH'}")
print(f"\nCocok {len(rows) - salah}/{len(rows)} truk")
spark.stop()

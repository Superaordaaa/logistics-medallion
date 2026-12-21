"""Demo: berapa file yang ditulis per tanggal dengan/tanpa repartition & coalesce.

Hasil telemetry_daily 1–7 Des ditulis 4 kali ke /opt/data/_demo_repartition/<varian>/, lalu file dihitung.

  MSYS_NO_PATHCONV=1 docker compose --profile spark run --rm spark \\
    /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 3g /opt/spark-jobs/demo_repartition.py
"""
import os
import shutil
import time

from pyspark.sql import functions as F

from telemetry_clean import get_spark
from telemetry_daily import build_daily, to_output

OUT = "/opt/data/_demo_repartition"

spark = get_spark("demo_repartition")
pings = spark.read.parquet("/opt/data/telemetry/pings").filter(F.col("dt").between("2026-12-01", "2026-12-07"))


def daily():
    return to_output(build_daily(pings))


variants = {
    "1_tanpa_apa2_AQE_mati": lambda: daily(),
    "2_tanpa_apa2_AQE_nyala": lambda: daily(),
    "3_coalesce_1": lambda: daily().coalesce(1),
    "4_repartition_dt": lambda: daily().repartition("dt"),
}

shutil.rmtree(OUT, ignore_errors=True)
rows = []
for name, make in variants.items():
    spark.conf.set("spark.sql.adaptive.enabled", "false" if "AQE_mati" in name else "true")
    df = make()
    n_part = df.rdd.getNumPartitions()
    t = time.time()
    df.write.mode("overwrite").partitionBy("dt").parquet(f"{OUT}/{name}")
    secs = time.time() - t
    per_dt = {d: len([f for f in fs if f.endswith(".parquet")])
              for d, _, fs in os.walk(f"{OUT}/{name}") if "dt=" in d}
    rows.append((name, n_part, sum(per_dt.values()), min(per_dt.values()), max(per_dt.values()), secs))

print(f"\n{'varian':26} {'partisi*':>8} {'total file':>10} {'file/tgl min–maks':>18} {'detik':>6}")
for name, n_part, total, lo, hi, secs in rows:
    print(f"{name:26} {n_part:>8} {total:>10} {f'{lo}–{hi}':>18} {secs:>6.1f}")
print("* partisi = jumlah potongan sebelum write (dibaca dari rencana; dengan AQE angka aslinya ditentukan saat jalan)")
print("Contoh isi satu folder (varian 1):", sorted(os.listdir(f"{OUT}/1_tanpa_apa2_AQE_mati/dt=2026-12-01"))[:4], "...")
spark.stop()

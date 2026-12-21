"""Benchmark Fase 5a: query SQL yang sama dengan Postgres & BigQuery (include/benchmark/telemetry_query.sql),
dijalankan Spark SQL langsung di atas Parquet 30 hari. 3×, cetak waktu + hasil ringkas.

  MSYS_NO_PATHCONV=1 docker compose --profile spark run --rm spark \\
    /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 3g /opt/spark-jobs/benchmark_telemetry.py
"""
import statistics
import time

from pyspark.sql import functions as F

from benchmark.run import RUNS, summary
from benchmark.sql import END, START, render
from telemetry_clean import get_spark

t0 = time.time()
spark = get_spark("benchmark_telemetry")
print(f"\n  start Spark (JVM + session): {time.time() - t0:.1f} dtk")
(spark.read.parquet("/opt/data/telemetry/pings")
 .filter(F.col("dt").between(START, END))      # partition pruning: cuma 30 folder dt= yang dibuka
 .createOrReplaceTempView("pings"))
sql = render("spark", "pings")
times = []
for i in range(RUNS):
    t = time.time()
    rows = spark.sql(sql).collect()
    times.append(time.time() - t)
    print(f"  run {i + 1}: {times[-1]:.1f} dtk")
print(f"[spark] median {statistics.median(times):.1f} dtk | {summary(rows)}")
spark.stop()

"""Fase 5a langkah 6: ringkasan harian per truk dari telemetri kotor, dicocokkan dengan kunci jawaban.

Tiap metrik cuma dibersihkan dari kotoran yang memengaruhinya:
  km              dedupe + buang odometer error (fungsi dari telemetry_clean.py)
  moving_hours    dedupe saja. Ping odometer error tetap dipakai, ignition_on-nya masih benar.
                  Dihitung dari selisih waktu ke ping berikutnya (bukan jumlah ping × 10 detik),
                  supaya jeda sinyal hilang saat jalan tetap terhitung jalan. Jeda yang menyeberang
                  jalan → berhenti tidak bisa dipulihkan persis, jadi ditaksir dari odometer (ESTIMASI).
  stops_over_30m  dedupe saja. Stop = rangkaian ping mesin mati yang diapit ping jalan di HARI YANG SAMA,
                  lamanya >= 30 menit. Parkir sebelum berangkat, setelah sampai, dan libur tidak dihitung;
                  macet juga tidak (mesin hidup, speed 3–15).
  avg_speed_kmh   km / moving_hours (tahan terhadap jeda sinyal; rata-rata kolom speed tidak). Tidak ada kunci.
  max_speed_kmh   max speed_kmh. GPS loncat & odometer error tidak menyentuh kolom speed. Tidak ada kunci.

Output: <out>/dt=YYYY-MM-DD/part-*.parquet, satu baris per truk per hari (default /opt/data/telemetry_daily,
bukan di dalam telemetry/: folder itu milik uid Airflow dan tidak bisa ditulisi uid Spark). Rerun satu tanggal
hanya menimpa folder tanggal itu. long_stop_hours ±10 detik lebih panjang dari bagian berhenti di idle_hours,
karena stop diukur mulai ping jalan terakhir.

  MSYS_NO_PATHCONV=1 docker compose --profile spark run --rm spark \\
    /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 3g /opt/spark-jobs/telemetry_daily.py \\
    [--start 2026-12-01 [--end 2026-12-16]] [--check]

local[4] + 3g: dua window berantai (per truk lintas hari, lalu per truk-hari) kena OOM dengan local[*] + 2g,
karena 8 task berbagi memori eksekusi. 4 task = jatah memori per task 3–4× lebih besar.
"""
import argparse
import sys
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from telemetry_clean import dedupe, flag_odometer, get_spark, km_per_day, with_odo_delta

STOP_MIN_SECONDS = 30 * 60


def moving_per_day(flagged):
    """Jam jalan, jam total perjalanan, kecepatan maks per truk-hari. Input: hasil flag_odometer (sudah dedupe).

    Tiap ping 'memiliki' waktu dari dirinya sampai ping berikutnya. Kalau mesinnya hidup, waktu itu dihitung jalan.
    Partisi per truk + hari: perjalanan selalu selesai sebelum tengah malam, jadi hari bisa dihitung terpisah.
    Ping terakhir hari itu tidak punya ping berikutnya → 10 detik (jarak ping normal).

    Kasus khusus: ping jalan, lalu sinyal hilang, lalu ping berikutnya sudah berhenti. Kapan truk berhenti di
    dalam jeda itu tidak tercatat. Taksirannya: jarak odometer di jeda ÷ kecepatan ping terakhir
    (maksimal sepanjang jeda). Kalau odometer salah satu ping rusak, pakai 10 detik.
    """
    w = Window.partitionBy("truck_id", "dt").orderBy("event_ts")
    nxt = lambda c: F.lead(c).over(w)  # noqa: E731
    gap = F.coalesce(F.unix_timestamp(nxt("event_ts")) - F.unix_timestamp("event_ts"), F.lit(10))
    stops_in_gap = F.col("ignition_on") & ~nxt("ignition_on") & (gap > 10)
    est = F.when(F.col("odometer_bad") | nxt("odometer_bad") | (F.col("speed_kmh") <= 0), F.lit(10.0)) \
           .otherwise(F.least(gap.cast("double"),
                              (nxt("odometer_km") - F.col("odometer_km")) / F.col("speed_kmh") * 3600))
    moving_secs = F.when(stops_in_gap, est).when(F.col("ignition_on"), gap).otherwise(0)
    return (flagged
            .withColumn("moving_secs", moving_secs)
            .groupBy("dt", "truck_id")
            .agg((F.sum("moving_secs") / 3600).alias("moving_hours_found"),
                 # Perjalanan = ping jalan pertama s.d. AKHIR jatah waktu ping jalan terakhir. Kalau cuma s.d.
                 # ping terakhir + 10 detik, jeda sinyal saat tiba (jatahnya bisa menit-an) membuat
                 # jam jalan > jam perjalanan dan idle negatif (ketahuan oleh test dbt assert_truck_hours_valid).
                 ((F.max(F.when(F.col("ignition_on"), F.unix_timestamp("event_ts") + F.col("moving_secs")))
                   - F.min(F.when(F.col("ignition_on"), F.unix_timestamp("event_ts")))) / 3600)
                 .alias("trip_hours"),
                 F.max("speed_kmh").alias("max_speed_kmh")))


def stops_per_day(deduped):
    """Gaps-and-islands: potong ping jadi rangkaian (island) status mesin yang sama, lalu cari rangkaian
    mesin mati yang diapit rangkaian jalan.

    1. changed = 1 kalau ignition_on beda dari ping sebelumnya
    2. run_id  = jumlah kumulatif changed → semua ping dalam satu rangkaian punya run_id sama
    3. per rangkaian: mulai, selesai, status mesin
    4. rangkaian mati yang punya rangkaian sebelum DAN sesudah di hari itu = berhenti di tengah perjalanan
       (rangkaian sebelum/sesudahnya pasti jalan, karena rangkaian bergantian status)
    Lama berhenti = ping jalan pertama sesudahnya − ping jalan terakhir sebelumnya. Kalau diukur dari ping mati
    pertama, jeda sinyal (sampai 10 menit) di awal istirahat bisa memotong istirahat 35 menit jadi 25 menit
    dan stopnya lolos. Cara ini paling-paling kelebihan sepanjang jeda, dan karena cuma rangkaian mesin mati
    yang dihitung, jeda sinyal saat jalan tidak akan pernah jadi stop.
    """
    w = Window.partitionBy("truck_id", "dt").orderBy("event_ts")
    runs = (deduped
            .withColumn("changed", (F.col("ignition_on") != F.lag("ignition_on").over(w)).cast("int"))
            .withColumn("run_id", F.sum(F.coalesce(F.col("changed"), F.lit(0))).over(w))
            .groupBy("dt", "truck_id", "run_id")
            .agg(F.first("ignition_on").alias("ignition_on"), F.min("event_ts").alias("run_start"),
                 F.max("event_ts").alias("run_end")))
    wr = Window.partitionBy("truck_id", "dt").orderBy("run_id")
    stops = (runs
             .withColumn("next_start", F.lead("run_start").over(wr))
             .withColumn("prev_end", F.lag("run_end").over(wr))
             .filter(~F.col("ignition_on") & F.col("prev_end").isNotNull() & F.col("next_start").isNotNull())
             .withColumn("stop_secs", F.unix_timestamp("next_start") - F.unix_timestamp("prev_end")))
    return (stops.groupBy("dt", "truck_id")
            .agg(F.sum((F.col("stop_secs") >= STOP_MIN_SECONDS).cast("int")).alias("stops_found"),
                 (F.sum(F.when(F.col("stop_secs") >= STOP_MIN_SECONDS, F.col("stop_secs"))) / 3600)
                 .alias("long_stop_hours")))


def build_daily(pings):
    deduped = dedupe(pings)
    flagged = flag_odometer(deduped)
    km = km_per_day(with_odo_delta(flagged))
    return (km
            .join(moving_per_day(flagged), ["dt", "truck_id"], "full")
            .join(stops_per_day(deduped), ["dt", "truck_id"], "left")
            .fillna(0, ["stops_found", "long_stop_hours"])
            .fillna(0.0, ["trip_hours"])
            .withColumn("idle_hours", F.col("trip_hours") - F.col("moving_hours_found"))
            .withColumn("avg_speed_kmh",
                        F.when(F.col("moving_hours_found") > 0, F.col("km_found") / F.col("moving_hours_found"))))


OUTPUT_COLUMNS = ["truck_id", "km", "moving_hours", "idle_hours", "trip_hours", "avg_speed_kmh", "max_speed_kmh",
                  "stops_over_30m", "long_stop_hours", "dt"]


def to_output(daily):
    """Nama kolom final (tanpa akhiran _found) + pembulatan, siap ditulis."""
    return (daily
            .withColumnRenamed("km_found", "km")
            .withColumnRenamed("moving_hours_found", "moving_hours")
            .withColumnRenamed("stops_found", "stops_over_30m")
            .withColumn("stops_over_30m", F.col("stops_over_30m").cast("int"))
            .select(*[F.round(c, 4).alias(c) if c.endswith(("hours", "kmh")) or c == "km" else F.col(c)
                      for c in OUTPUT_COLUMNS]))


def check_against_truth(daily, truth):
    """Cocokkan dengan kunci jawaban generator. Return True kalau lolos:
    km & stop cocok semua, tidak ada truk-hari hilang, jam jalan meleset maksimal 10 menit (estimasi jeda sinyal)."""
    check = daily.join(truth, ["dt", "truck_id"], "full").cache()
    n = check.count()
    km_bad = F.abs(F.col("km_found") - F.col("km")) >= 0.01
    mv_diff = F.abs(F.col("moving_hours_found") - F.col("moving_hours")) * 3600   # detik
    stop_bad = F.col("stops_found") != F.col("stops_over_30m")
    missing = F.col("km_found").isNull() | F.col("km").isNull()

    n_missing, n_km_bad = check.filter(missing).count(), check.filter(km_bad).count()
    n_stop_bad, n_mv_over = check.filter(stop_bad).count(), check.filter(mv_diff > 600).count()
    print(f"\nTruk-hari: {n} (hilang di salah satu sisi: {n_missing})")
    print(f"Jarak cocok (selisih < 10 m)      : {n - n_km_bad}/{n}")
    print(f"Jam jalan persis (selisih < 1 dtk): {check.filter(mv_diff < 1).count()}/{n}")
    print(f"Jam jalan selisih <= 1 menit      : {check.filter(mv_diff <= 60).count()}/{n}")
    print(f"Stop > 30 menit cocok             : {n - n_stop_bad}/{n}")
    bad = check.filter(km_bad | (mv_diff > 60) | stop_bad | missing)
    if bad.take(1):
        print("Contoh yang meleset:")
        bad.select("dt", "truck_id", "km_found", "km", "moving_hours_found", "moving_hours", "stops_found",
                   "stops_over_30m", "gap_pings").show(8)
    passed = n_missing == n_km_bad == n_stop_bad == n_mv_over == 0
    print("CEK LOLOS" if passed else "CEK GAGAL")
    check.unpersist()
    return passed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", help="tanggal pertama (YYYY-MM-DD); kosong = semua")
    ap.add_argument("--end", help="tanggal terakhir; kosong = sama dengan --start")
    ap.add_argument("--src", default="/opt/data/telemetry")
    ap.add_argument("--out", default="/opt/data/telemetry_daily")
    ap.add_argument("--check", action="store_true", help="cocokkan dengan kunci jawaban generator (truth/)")
    a = ap.parse_args()

    spark = get_spark("telemetry_daily")
    # Overwrite dinamis: cuma folder dt= yang ada di hasil yang ditimpa, tanggal lain tidak tersentuh.
    # Jadi menjalankan ulang satu hari aman (idempotent) dan tidak menghapus hari lain.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    t0 = time.time()

    pings = spark.read.parquet(f"{a.src}/pings")
    truth = spark.read.parquet(f"{a.src}/truth")
    if a.start:
        # Filter di kolom partisi → Spark cuma membuka folder dt= yang diminta (partition pruning)
        rng = F.col("dt").between(a.start, a.end or a.start)
        pings, truth = pings.filter(rng), truth.filter(rng)

    daily = build_daily(pings).cache()
    rows = daily.count()
    if rows == 0:
        sys.exit(f"tidak ada ping untuk {a.start}..{a.end or a.start}")

    passed = check_against_truth(daily, truth) if a.check else True

    # 1 file per tanggal. repartition("dt"), bukan coalesce(1): coalesce membuat tahap setelah shuffle terakhir
    # (join antar 3 agregasi) jalan di 1 task, dan terukur 8% lebih lambat (docs/benchmark-telemetry.md, Tuning).
    # Shuffle 30 baris/hari jauh lebih murah. Kalau satu tanggal sudah ratusan MB: tambah salt atau maxRecordsPerFile.
    to_output(daily).repartition("dt").write.mode("overwrite").partitionBy("dt").parquet(a.out)
    print(f"Tulis {rows} baris ke {a.out} dalam {time.time() - t0:.0f} detik")
    spark.stop()
    if not passed:
        sys.exit(1)


if __name__ == "__main__":
    main()

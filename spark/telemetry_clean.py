"""Fase 5a langkah 5: bersihkan telemetri GPS, lalu cocokkan dengan kunci jawaban generator.

Sejauh ini: (1) buang ping dobel, (2) urutkan per truk, (3) buang odometer error.
Fungsinya dipakai ulang oleh telemetry_daily.py.

  MSYS_NO_PATHCONV=1 docker compose --profile spark run --rm spark \\
    /opt/spark/bin/spark-submit --driver-memory 2g /opt/spark-jobs/telemetry_clean.py
"""
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

MAX_SPEED_KMH = 150   # batas fisik truk, sedikit di atas kecepatan tertinggi yang mungkin muncul

def max_km(ts_a, ts_b):
    """Jarak terjauh yang masuk akal di antara dua waktu = kecepatan maks × selisih jam."""
    return F.abs(F.unix_timestamp(ts_a) - F.unix_timestamp(ts_b)) / 3600 * MAX_SPEED_KMH


def _ok(earlier_odo, earlier_ts, later_odo, later_ts):
    delta = later_odo - earlier_odo
    return earlier_odo.isNull() | later_odo.isNull() | (
        (delta >= 0) & (delta <= max_km(earlier_ts, later_ts) + 0.001))


def dedupe(pings):
    """1. Ping dobel: truck_id + event_ts sama persis."""
    return pings.dropDuplicates(["truck_id", "event_ts"])


def flag_odometer(deduped):
    """2–3. Tandai odometer error (kolom odometer_bad), urut per truk lintas hari (tengah malam aman).

    Odometer: 0 <= selisih <= kecepatan maks × selisih waktu.
    Satu ping rusak membuat DUA selisih melanggar: ke ping sebelumnya dan ke ping sesudahnya.
    Jadi ping dianggap rusak kalau tidak cocok dengan tetangga kiri DAN kanan.
    Ping normal di sebelahnya cuma melanggar ke satu sisi, jadi tidak ikut terbuang.
    """
    w = Window.partitionBy("truck_id").orderBy("event_ts")
    with_neighbors = (deduped
                      .withColumn("prev_odo", F.lag("odometer_km").over(w))
                      .withColumn("prev_ts", F.lag("event_ts").over(w))
                      .withColumn("next_odo", F.lead("odometer_km").over(w))
                      .withColumn("next_ts", F.lead("event_ts").over(w)))
    return (with_neighbors
            .withColumn("odometer_bad",
                        ~_ok(F.col("prev_odo"), F.col("prev_ts"), F.col("odometer_km"), F.col("event_ts"))
                        & ~_ok(F.col("odometer_km"), F.col("event_ts"), F.col("next_odo"), F.col("next_ts")))
            .drop("prev_odo", "prev_ts", "next_odo", "next_ts"))


def with_odo_delta(flagged):
    """Buang ping odometer rusak, lalu hitung ulang selisih odometer ke ping sebelumnya."""
    w = Window.partitionBy("truck_id").orderBy("event_ts")
    return (flagged.filter(~F.col("odometer_bad"))
            .withColumn("odo_delta", F.col("odometer_km") - F.lag("odometer_km").over(w)))


def km_per_day(clean):
    """km per hari = jumlah selisih yang terjadi di hari itu. Selisih ping pertama tiap hari menyeberang dari
    23:59:50 kemarin ke 00:00:00, isinya 0 karena truk selalu parkir di tengah malam."""
    return (clean.groupBy("dt", "truck_id")
            .agg(F.coalesce(F.sum(F.when(F.to_date("event_ts") == F.col("dt"), F.col("odo_delta"))), F.lit(0.0))
                 .alias("km_found")))


def get_spark(app_name):
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    spark = get_spark("telemetry_clean")
    start = time.time()
    pings = spark.read.parquet("/opt/data/telemetry/pings")
    truth = spark.read.parquet("/opt/data/telemetry/truth")
    flagged = flag_odometer(dedupe(pings))
    clean = with_odo_delta(flagged)

    daily = (flagged.groupBy("dt", "truck_id")
             .agg(F.sum(F.col("odometer_bad").cast("int")).alias("odometer_glitches_found"))
             .join(km_per_day(clean), ["dt", "truck_id"]))

    check = daily.join(truth, ["dt", "truck_id"], "full").cache()
    n = check.count()
    glitch_ok = check.filter(F.col("odometer_glitches_found") == F.col("odometer_glitches")).count()
    km_ok = check.filter(F.abs(F.col("km_found") - F.col("km")) < 0.01).count()
    print(f"\nTruk-hari: {n}")
    print(f"Odometer error ketemu persis : {glitch_ok}/{n} "
          f"(total {check.agg(F.sum('odometer_glitches_found')).first()[0]} vs kunci {check.agg(F.sum('odometer_glitches')).first()[0]})")
    print(f"Jarak cocok (selisih < 10 m)  : {km_ok}/{n}")
    check.filter((F.col("odometer_glitches_found") != F.col("odometer_glitches"))
                 | (F.abs(F.col("km_found") - F.col("km")) >= 0.01)) \
         .select("dt", "truck_id", "odometer_glitches_found", "odometer_glitches", "km_found", "km").show(5)
    print(f"Waktu total: {time.time() - start:.0f} detik")
    spark.stop()


if __name__ == "__main__":
    main()

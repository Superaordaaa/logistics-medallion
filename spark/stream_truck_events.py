"""Fase 5b: Spark Structured Streaming dari Kafka `truck-events` → ringkasan 5 menit per truk (Parquet).

Alur per micro-batch:
  1. baca pesan Kafka baru (offset dicatat di checkpoint, jadi restart lanjut dari offset terakhir)
  2. parse JSON dengan schema eksplisit (bukan inferSchema: stream tidak bisa "melihat dulu" isinya)
  3. watermark 10 menit di event_ts: event yang lebih tua dari (event_ts terbaru − 10 menit) boleh dibuang
  4. dropDuplicatesWithinWatermark(event_id): event dobel dari device dibuang, state-nya ikut dibersihkan watermark
  5. window 5 menit per truk, output mode append: window baru ditulis setelah watermark melewati ujungnya
  6. sink Parquet per tanggal + checkpoint

  MSYS_NO_PATHCONV=1 docker compose --profile spark run --rm spark /opt/spark/bin/spark-submit \\
    --master "local[4]" --driver-memory 2g \\
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/opt/data/.ivy2 \\
    /opt/spark-jobs/stream_truck_events.py [--trigger "5 minutes" | --available-now --max-offsets 1000]

Fase 6 (GCP): --source files --input gs://.../stream/raw membaca NDJSON hasil jembatan Pub/Sub
(include/streaming/pubsub.py), satu file per micro-batch. Jam kirim simulasi diambil dari field sent_at,
pengganti timestamp pesan Kafka. Logika watermark/dedupe/window di bawah sama persis untuk kedua source.
"""
import argparse
import json
import time

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType

from telemetry_clean import get_spark

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("truck_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_ts", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("speed_kmh", DoubleType()),
    StructField("odometer_km", DoubleType()),
    StructField("ignition_on", BooleanType()),
])

ap = argparse.ArgumentParser()
ap.add_argument("--bootstrap", default="kafka:19092")
ap.add_argument("--topic", default="truck-events")
ap.add_argument("--out", default="/opt/data/streaming/truck_window_5m")
ap.add_argument("--checkpoint", default="/opt/data/streaming/checkpoints/truck_window_5m")
ap.add_argument("--trigger", default="5 minutes", help="jeda antar micro-batch (waktu nyata)")
ap.add_argument("--available-now", action="store_true", help="proses semua yang sudah ada di topic, lalu berhenti")
ap.add_argument("--max-offsets", type=int, help="batas pesan per micro-batch (maxOffsetsPerTrigger)")
ap.add_argument("--source", choices=["kafka", "files"], default="kafka")
ap.add_argument("--input", help="--source files: folder NDJSON (satu file = satu micro-batch)")
a = ap.parse_args()

spark = get_spark("stream_truck_events")
spark.conf.set("spark.sql.shuffle.partitions", "4")   # default 200: terlalu banyak task untuk ±1000 event per batch

if a.source == "kafka":
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", a.bootstrap)
              .option("subscribe", a.topic)
              .option("startingOffsets", "earliest"))   # cuma dipakai saat checkpoint belum ada
    if a.max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", a.max_offsets)
    raw = (reader.load()
           .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
                   F.col("timestamp").alias("kafka_ts"))   # = jam simulasi saat dikirim producer
           .select("e.*", "kafka_ts"))
else:
    raw = (spark.readStream.schema(StructType(EVENT_SCHEMA.fields + [StructField("sent_at", StringType())]))
           .option("maxFilesPerTrigger", 1)                # 1 file (1000 event) = 1 micro-batch, setara --max-offsets 1000
           .json(a.input)
           .withColumn("kafka_ts", F.to_timestamp("sent_at"))
           .drop("sent_at"))

events = (raw
          .filter(F.col("event_id").isNotNull())            # JSON rusak → semua kolom null → buang
          .withColumn("event_ts", F.to_timestamp("event_ts"))
          .withColumn("late_secs", F.unix_timestamp("kafka_ts") - F.unix_timestamp("event_ts")))

windows = (events
           .withWatermark("event_ts", "10 minutes")
           .dropDuplicatesWithinWatermark(["event_id"])
           .groupBy(F.window("event_ts", "5 minutes"), "truck_id")
           .agg(F.count("*").alias("pings"),
                F.sum(F.col("ignition_on").cast("int")).alias("moving_pings"),
                (F.max("odometer_km") - F.min("odometer_km")).alias("km"),
                F.avg("speed_kmh").alias("avg_speed_kmh"),
                F.max("speed_kmh").alias("max_speed_kmh"),
                F.max_by("lat", "event_ts").alias("last_lat"),
                F.max_by("lon", "event_ts").alias("last_lon"),
                F.max("event_ts").alias("last_event_ts"),
                F.max("late_secs").alias("max_late_secs"))
           .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                   "truck_id", "pings", "moving_pings", "km", "avg_speed_kmh", "max_speed_kmh",
                   "last_lat", "last_lon", "last_event_ts", "max_late_secs",
                   F.to_date(F.col("window.start")).alias("dt")))

writer = (windows.writeStream.format("parquet")
          .option("path", a.out)
          .option("checkpointLocation", a.checkpoint)
          .outputMode("append")
          .partitionBy("dt"))
writer = writer.trigger(availableNow=True) if a.available_now else writer.trigger(processingTime=a.trigger)

class Progress(StreamingQueryListener):
    """Spark memanggil onQueryProgress setiap micro-batch selesai (polling lastProgress bisa melewatkan batch)."""
    def __init__(self):
        self.batches, self.dropped = 0, 0

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        d = sum(op.numRowsDroppedByWatermark for op in p.stateOperators)
        self.batches, self.dropped = self.batches + 1, self.dropped + d
        print(f"  batch {p.batchId}: {p.numInputRows} event masuk, watermark {p.eventTime.get('watermark')}, "
              f"dibuang watermark {d}, state {sum(op.numRowsTotal for op in p.stateOperators)} baris", flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


progress = Progress()
spark.streams.addListener(progress)
t0 = time.time()
query = writer.start()
query.awaitTermination()
time.sleep(2)   # listener dipanggil asinkron: beri waktu progress batch terakhir sampai
print(json.dumps({"batches": progress.batches, "dropped_by_watermark": progress.dropped,
                  "seconds": round(time.time() - t0)}))
spark.stop()

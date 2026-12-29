# Fase 5: Spark + Kafka

Lihat juga ADR-0005 (kenapa Spark cuma dipakai di sini).

## 5a. Spark batch: telemetri GPS

```
generator telemetri (Parquet, partisi dt=YYYY-MM-DD, ±50–100 juta baris)
   → Spark job telemetry_daily (local mode, dipanggil Airflow)
   → Parquet agregat harian per truk
   → load job ke bronze.raw_truck_daily → dbt → gold.fct_truck_utilization
```

Metrik per truk per hari: jarak tempuh, jam jalan vs idle, kecepatan rata-rata/maks,
jumlah stop > 30 menit.

Benchmark yang dicatat (bahan post): agregasi yang sama di Spark vs Postgres vs BigQuery,
dalam waktu eksekusi dan bytes scanned.

## 5b. Kafka + Spark Structured Streaming

Sandbox BigQuery nggak support streaming insert, jadi sink-nya micro-batch:

```
producer.py  -- event GPS/status truk -->  Kafka topic `truck-events`
Spark Structured Streaming
   - schema JSON eksplisit
   - watermark 10 menit, window 5 menit per truk
   - trigger processingTime 5 menit
   - sink Parquet + checkpoint
   → data/landing/events/ → load job ke bronze.raw_truck_events → dbt
```

Nyalain:
```bash
docker compose --profile streaming up -d kafka   # Kafka 3.8 (KRaft, tanpa Zookeeper), heap 512 MB, ±300 MB RAM
bash scripts/kafka_topics.sh                     # buat topic truck-events (3 partition, retensi 7 hari)
```
Kafka dari host: `localhost:9092`, dari container lain: `kafka:19092`.
Auto-create topic dimatikan: kirim ke topic yang belum dibuat → `UNKNOWN_TOPIC_OR_PARTITION`, bukan topic baru diam-diam.
Key event = `truck_id`, jadi semua event satu truk masuk partition yang sama dan urutannya terjaga
(30 truk tersebar 11 / 7 / 12 di 3 partition).

Jalankan (dari root repo, Git Bash pakai `MSYS_NO_PATHCONV=1`):
```bash
# 1. kirim event: 21 Des 05:00–07:00, 60× lebih cepat (--speed 0 = secepatnya)
docker compose --profile streaming run --rm producer python producer.py --day 2026-12-21 --start 05:00 --end 07:00 --speed 60
# 2. stream → Parquet 5 menit per truk (availableNow = proses yang ada lalu berhenti; tanpa itu jalan terus tiap --trigger)
docker compose --profile spark run --rm spark /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 2g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/opt/data/.ivy2 \
  /opt/spark-jobs/stream_truck_events.py --available-now --max-offsets 1000
# 3. cocokkan dengan kunci jawaban producer
docker compose --profile spark run --rm spark /opt/spark/bin/spark-submit /opt/spark-jobs/check_stream.py --day 2026-12-21
```
Timestamp pesan Kafka = jam simulasi saat dikirim, jadi `late_secs` = timestamp Kafka − `event_ts`.
Retensi topic 7 hari dihitung dari timestamp itu: memutar hari yang sudah lewat 7 hari → event langsung dihapus Kafka.

Watermark cuma menjamin satu arah: telat < 10 menit pasti dihitung. Yang lebih telat boleh dibuang, tapi watermark baru
naik di akhir micro-batch, jadi toleransi efektifnya ±10 menit + panjang satu batch (uji pertama: 11 dari 47 dibuang).

Load ke bronze & gold:
```bash
# otomatis tiap jam lewat DAG truck_stream_hourly; manual:
docker compose exec airflow-scheduler python -m loader.load_truck_windows --target local   # incremental, aman diulang
cd dbt/logistics_dwh && dbt build --select stg_truck_window_5m+   # → gold.mart_truck_live_status
```

### Exactly-once (diuji 22 Des 2026)
Checkpoint menyimpan `offsets/` (rentang Kafka yang AKAN diproses, ditulis sebelum batch), `commits/` (batch selesai,
ditulis setelah output aman), dan `state/` (window yang belum selesai + event_id untuk dedupe).
- Job di-`docker kill` saat `offsets/8` ada tapi `commits/8` belum: folder berisi 32 file Parquet, log `_spark_metadata`
  cuma mencatat 28. Restart mengulang batch 8 dengan offset yang sama persis (`{"2":6212,"1":3624,"0":5693}`).
- Tanpa sengaja ada 2 job di 1 checkpoint (script uji lama masih jalan): Spark menghentikan satu dengan
  `CONCURRENT_STREAM_LOG_UPDATE`, yang lain lanjut.
- Hasil akhir cocok dengan kunci jawaban (630 window, 0 kurang/lebih). Loader cuma memuat 44 file yang tercatat di log,
  4 file yatim diabaikan.
- Pelajaran laptop: sleep atau RAM penuh (DAG `telemetry_daily` 3 GB jalan bersamaan) membuat executor kehilangan
  kontak dengan driver (`NullPointerException` di heartbeater). Stream lokal cocok untuk belajar, bukan untuk jalan terus.

Contoh event:
```json
{"event_id": "...", "shipment_id": "SHP202612100012", "truck_id": "T007",
 "event_type": "GPS_PING|PICKUP|ARRIVED|DELIVERED", "lat": -6.2, "lon": 106.8,
 "speed_kmh": 62, "event_ts": "2026-12-10T08:15:00"}
```

Uji ketahanan: matikan job streaming di tengah jalan, nyalakan lagi dari checkpoint,
pastikan nggak ada event dobel di bronze/silver.

Catatan kuota: batch load per tabel ada batas harian, jadi load tiap 15–30 menit aja, jangan per event.

## Fase 6 (cloud): Pub/Sub → GCS → Spark Structured Streaming di Dataproc Serverless
Spark tidak punya source untuk Pub/Sub standar (connector Pub/Sub Lite sudah dimatikan Google), jadi Pub/Sub
dijembatani ke file (`include/streaming/pubsub.py`, workflow `stream-demo` di `infra/`):

1. `stream-produce`: jadwal yang sama dengan `producer.py` (event telat & dobel ikut) → topic `truck-events`.
   Jam kirim simulasi dibawa di field `sent_at`, karena `publish_time` Pub/Sub tidak bisa diatur.
2. `stream-pull`: tarik semua pesan, urutkan menurut `sent_at`, tulis 1000 event per file NDJSON ke GCS,
   baru **ack setelah semua file terunggah**. Gagal sebelum ack → Pub/Sub mengirim ulang; dobelnya dibuang Spark.
3. `stream_truck_events.py --source files`: `maxFilesPerTrigger=1`, jadi 1 file = 1 micro-batch (setara
   `--max-offsets 1000`). Checkpoint & sink di GCS.
4. `stream-load` → `bronze.raw_truck_window_5m`, lalu `dbt build --select stg_truck_window_5m+`.

Jaminannya beda dari Kafka: bukan offset, tapi ack setelah tulis + dedupe `event_id` + checkpoint file source.

Hasil 29 Des (21 Des 05:00–07:00): 21.647 event, 22 file, 23 micro-batch, **630 window** seperti run Kafka.
Event telat > 10 menit yang dibuang watermark 12 dari 47 (Kafka: 11), karena batas micro-batch beda; jadi ping
18.888 vs 18.894. Keduanya dalam batas kunci jawaban (`check_stream.py` lolos untuk jalur file).

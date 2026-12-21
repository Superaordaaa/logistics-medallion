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

Contoh event:
```json
{"event_id": "...", "shipment_id": "SHP202612100012", "truck_id": "T007",
 "event_type": "GPS_PING|PICKUP|ARRIVED|DELIVERED", "lat": -6.2, "lon": 106.8,
 "speed_kmh": 62, "event_ts": "2026-12-10T08:15:00"}
```

Uji ketahanan: matikan job streaming di tengah jalan, nyalakan lagi dari checkpoint,
pastikan nggak ada event dobel di bronze/silver.

Catatan kuota: batch load per tabel ada batas harian, jadi load tiap 15–30 menit aja, jangan per event.

## Fase 6 (cloud)
- Kafka → Pub/Sub
- Spark lokal → Dataproc Serverless (per batch, data di GCS, output via spark-bigquery connector)

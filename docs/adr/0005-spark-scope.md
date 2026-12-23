# ADR-0005: Spark hanya untuk telemetri besar & streaming

**Status:** Accepted (22 Des 2026, setelah Fase 5) · **Tanggal:** 2026-12-14

## Konteks
Data shipment cuma ribuan baris per hari (sejak 22 Des 2026 malah ±115 baris bronze, ±29 shipment per hari). dbt + SQL (Postgres/BigQuery) lebih sederhana,
lebih murah, dan lebih mudah dites untuk ukuran ini. Telemetri GPS truk lain cerita:
ping per menit × puluhan truk × berbulan-bulan = puluhan sampai ratusan juta baris,
plus event real-time dari Kafka yang butuh windowing, watermark, dan checkpoint.

## Keputusan
- Shipment, master data, dan mart tetap di **dbt/SQL**.
- **Spark (PySpark)** dipakai untuk:
  1. Batch `telemetry_daily`: agregasi telemetri historis (Parquet, partisi per tanggal) → bronze.
  2. **Structured Streaming** dari Kafka: window per truk, watermark, sink Parquet micro-batch + checkpoint.
- Lokal: image resmi `apache/spark`, local mode, di profile compose `spark`.
- Cloud (Fase 6): **Dataproc Serverless** per batch, bukan cluster yang nyala terus.
- Output Spark tetap masuk lewat bronze, jadi kontrak medallion nggak berubah.

## Konsekuensi
- ✅ Spark dipakai di tempat yang memang butuh skala/stream. Ini bisa dijelaskan dan dibuktikan lewat benchmark.
- ✅ Satu pola ingest untuk semua sumber (landing → bronze → dbt).
- ⚠️ Nambah komponen berat (JVM) di laptop: perlu profile terpisah & batas memori.
- ⚠️ Dua engine transformasi (Spark & dbt): batasnya harus jelas, yaitu Spark sampai bronze/agregat harian, dbt dari silver ke atas.

## Bukti (Fase 5, 21–22 Des 2026)
- Benchmark 7,76 jt ping, query yang sama: Postgres 51,0 dtk, Spark local 23,9 dtk, BigQuery 3,2 dtk / 289 MiB
  ([benchmark-telemetry.md](../benchmark-telemetry.md)). Spark layak untuk agregasi telemetri di laptop; shipment tetap SQL.
- Structured Streaming lolos uji exactly-once (container dimatikan di tengah batch, lanjut dari checkpoint tanpa dobel).
- Batas dijaga: Spark menulis sampai bronze (`raw_truck_daily`, `raw_truck_window_5m`), dbt dari silver ke atas.

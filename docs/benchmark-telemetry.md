# Benchmark telemetri: Spark vs Postgres vs BigQuery (Fase 5a)

**Tanggal:** 21 Des 2026 · **Pertanyaan:** untuk agregasi telemetri GPS, kapan Spark perlu, kapan SQL biasa cukup?

## Setup
- **Data:** ping GPS mentah 30 hari (17 Nov–16 Des 2026), 30 truk, 1 ping / 10 detik, sengaja kotor (dobel, odometer error,
  sinyal hilang). **7.760.239 baris.**
- **Query:** satu SQL yang sama di ketiga engine (`include/benchmark/telemetry_query.sql`). Yang beda cuma fungsi detik-epoch.
  Isinya: dedupe (`row_number`), window per truk-hari (`lag`/`lead`), lalu per truk-hari: km dari selisih odometer yang
  masuk akal, jam jalan, kecepatan maks, jumlah ping. Ini versi sederhana dari `spark/telemetry_daily.py`.
- **Cara ukur:** tiap engine 3×, diambil median. Waktu = kirim query sampai hasil (900 baris) diterima.
- **Mesin:** laptop, Docker 8 core / 7,7 GB dipakai bersama Airflow & Postgres.
  - Spark 3.5.3 local mode `local[4]`, driver 3 GB
  - Postgres 16 dengan setting default
  - BigQuery sandbox, cache dimatikan (`use_query_cache=False`)

Hasil ketiganya **identik**: 900 truk-hari, km 235.873,8, jam jalan 4.434,47, ping 7.737.739 (setelah dedupe).

## Hasil

| Engine | Median | Run 1 / 2 / 3 | Data yang dibaca | Ukuran data di engine |
|---|---|---|---|---|
| Postgres 16 | **51,0 dtk** | 51,0 / 63,2 / 50,7 | seluruh tabel (row store) | 631 MB |
| Spark local[4] | **23,9 dtk** | 40,2 / 22,7 / 23,9 | 30 folder `dt=` (partition pruning), kolom yang dipakai saja | 73 MB Parquet |
| BigQuery | **3,2 dtk** (2,0 dtk di server) | 3,1 / 3,2 / 4,8 | 289 MiB (6 kolom) | 407 MiB |

Tambahan:
- Spark butuh 2,9 dtk untuk start JVM + session. Run pertama 40 dtk karena file belum ada di cache OS dan JVM belum panas.
- BigQuery memakai ±35 *slot-second* per query dalam 2 dtk, jadi ±17 slot paralel. Laptop cuma punya 4 core untuk Spark.
- Postgres dengan `work_mem` 2 GB (semua sort masuk memori, tidak ada lagi `external merge` ke disk): **48,6 dtk**.
  Jadi yang membuat lambat bukan sort yang tumpah ke disk. Window function Postgres jalan di 1 core, dan row store
  membaca semua kolom.

## Biaya
- Query BigQuery: 3 × 289 MiB = 867 MiB dari jatah gratis 1 TiB/bulan (±0,08%). Dry-run gratis.
- Load job gratis. Storage 407 MiB cuma dipakai sementara: dataset `bench` langsung dihapus setelah benchmark
  (storage kembali ke 32,5 MiB).

## Kesimpulan
1. **Untuk volume ini, BigQuery menang telak:** ±7× lebih cepat dari Spark lokal dan ±16× dari Postgres, tanpa
   mengurus mesin. Tapi itu karena paralelisme yang tidak dimiliki laptop. Tiap query menghabiskan jatah scan, jadi
   kalau dijalankan berulang (mis. dashboard tiap menit), biayanya ikut naik.
2. **Spark lokal 2× lebih cepat dari Postgres** di mesin yang sama. Penyebabnya: Parquet kolumnar yang 8,6× lebih kecil
   dari tabel Postgres, partition pruning, dan window yang diparalelkan per truk di 4 core.
3. **Kenapa tetap Spark di pipeline ini (ADR-0005):** ping mentah tidak perlu masuk warehouse sama sekali. Spark meringkas
   7,7 juta baris jadi 900 baris di laptop, jadi BigQuery cuma menyimpan ringkasan (1,07 MiB untuk 186 hari), bukan
   ±400 MiB per 30 hari ping mentah. Jatah storage sandbox 10 GiB akan habis dalam ±2 tahun data kalau ping mentah dimuat.
4. **Postgres cukup** selama datanya cuma ringkasan harian (ribuan baris). Untuk jutaan baris dengan window function,
   dia yang pertama kewalahan.

## Batasan
- Satu ukuran data (30 hari). Skala lain (mis. 10× truk) belum diukur, jadi belum ada klaim tentang skala itu.
- Laptop dipakai bersama container lain; variasi antar run sampai ±25% (Postgres run 2, BigQuery run 3).
- Postgres tanpa index & setting default. Index `(truck_id, dt, event_ts)` bisa menghilangkan sort, tapi itu tuning
  khusus Postgres. Di sini ketiga engine diberi data apa adanya.

## Ulangi
```bash
docker compose exec airflow-scheduler python -m benchmark.load_pings postgres
docker compose exec airflow-scheduler python -m benchmark.load_pings bigquery     # ±407 MiB storage sementara
docker compose exec airflow-scheduler python -m benchmark.run postgres
docker compose exec airflow-scheduler python -m benchmark.run bigquery
MSYS_NO_PATHCONV=1 docker compose --profile spark run --rm spark \
  /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 3g /opt/spark-jobs/benchmark_telemetry.py
docker compose exec airflow-scheduler python -m benchmark.load_pings drop-bq      # wajib: kembalikan storage
```

# Project Plan: logistics-medallion

**Tujuan:** pipeline batch logistik dengan arsitektur medallion yang tumbuh bertahap:
**laptop (Postgres) → BigQuery → Spark untuk data besar & streaming → full GCP serverless**, dengan biaya terukur di setiap langkah
dan standar production-grade (CI, test, idempotency, observability, ADR).

**Ritme:** side project malam/weekend, ±6–8 jam/minggu, 1 post LinkedIn per minggu.
**Mulai:** 15 Des 2026 · **Fase 0–4:** ± pertengahan Feb 2027 · **Fase 5–7:** ± akhir Apr 2027.

---

## 💸 Aturan budget Rp0

1. Fase 0–5 hanya pakai laptop + **BigQuery sandbox** (tanpa kartu kredit, nggak bisa ketagih).
2. Fase 6 pakai **Free Trial $300 / 90 hari**. **Jangan pernah klik "Upgrade to paid account".**
3. Daftar Free Trial **baru di awal Fase 6**, setelah Terraform & container siap (jam 90 hari nggak bisa di-pause).
4. Nggak ada resource yang nyala 24 jam: no Composer permanen, no Cloud SQL, no VM.
5. Region cloud `us-central1` + dataset BigQuery `US` (free tier GCS berlaku di region US tertentu, cek ulang saat setup).
6. Budget alert $5 + counter FinOps + `maximum_bytes_billed`. Alert cuma memberi tahu, rem aslinya ada di guard.
7. Selesai demo → rekam/screenshot → `terraform destroy`.

---

## Ringkasan fase

| Fase | Minggu | Hasil | Git tag | Biaya |
|---|---|---|---|---|
| 0. Setup + CI | 1 | Stack jalan, CI hijau | `v0.0-setup` | Rp0 |
| 1. Medallion lokal | 1–3 | Bronze/silver/gold + dashboard di Postgres | `v0.1-postgres-local` | Rp0 |
| 2. FinOps foundation | 4 | Guard dry-run, counter usage, alert Telegram | `v0.2-finops` | Rp0 |
| 3. Migrasi ke BigQuery | 5–6 | Target `bq` jalan + rekonsiliasi lolos | `v0.3-bq-migration` | Rp0 (sandbox) |
| 4. Optimasi BigQuery | 7 | Partition/cluster + angka before/after | `v0.4-bq-optimized` | Rp0 (sandbox) |
| 5. Spark + Kafka | 8–12 | Spark batch telemetri besar + Structured Streaming | `v0.5-spark-streaming` | Rp0 |
| 6. Full GCP serverless | 13–16 | Terraform + Cloud Run + GCS + Pub/Sub + Dataproc Serverless | `v0.6-gcp` | Kredit trial |
| 7. Production-grade | 17–19* | Contracts, observability, backfill, lint blocking | `v1.0` | Rp0 |

\* Sebagian Fase 7 sudah jalan sejak awal (lihat daftar di bawah).

---

## Fase 0: Setup + CI (minggu 1)
- [x] Repo GitHub publik, push skeleton (14 Des) · tag `v0.0-setup` belum
- [x] `docker compose up -d --build`, Airflow & Postgres sehat (14 Des)
- [x] Unpause DAG `logistics_medallion`, catchup 1 Des sukses (13 run, 1–13 Des)
- [x] Pastikan GitHub Actions `ci` hijau (unit test, dbt build, freshness, incremental, idempotency) (run pertama 14 Des)
- [x] Badge CI di README

**Selesai kalau:** DAG hijau ≥ 3 hari berturut-turut dan CI hijau.

## Fase 1: Medallion lokal (minggu 1–3)
- [x] Backfill ±3 bulan: `python scripts/run_local_batch.py --start 2026-09-01 --end 2026-11-30`
- [x] Query contoh data sebelum vs sesudah silver (bahan post) → `docs/baseline.md`
- [x] `dim_date` + SCD2 customer (`dim_customer_history` dari riwayat bronze, bukan snapshot: ADR-0006)
- [x] Superset di compose, dashboard dari `mart_direct_margin_daily` (`bi/bootstrap.py`, screenshot `docs/img/superset_direct_margin.png`)
- [x] Cek diagram v0.1 di `docs/architecture/` sesuai kenyataan, update status
- [x] Catat baseline: waktu `dbt build`, jumlah baris tiap layer → `docs/baseline.md`

**Selesai kalau:** dashboard jalan + README lengkap → `v0.1-postgres-local`.

## Fase 2: FinOps foundation (minggu 4)
Kode ada di `include/finops/`, cara setup di `docs/finops.md`.
- [x] Project sandbox + service account (3 role, lihat `docs/finops.md`), dimajukan dari Fase 3
- [x] `finops/bq_guard.py`: dry-run sebelum query, tolak kalau > limit (minimum billing 10 MB dihitung)
- [x] Dataset `ops` + `ops.bq_usage_daily` dari `INFORMATION_SCHEMA.JOBS_BY_PROJECT` (`total_bytes_billed`)
- [x] Storage dari metadata tabel (`num_bytes`) vs jatah 10 GiB
- [x] Proyeksi akhir bulan + simulasi USD ($6.25/TiB di atas 1 TiB)
- [x] DAG `bq_cost_monitor` → Telegram (✅ aman / ⚠️ proyeksi > 70%)
- [x] Panel dashboard: kumulatif harian vs batas 1 TiB (`bi/bootstrap.py finops-bigquery`, data disalin ke Postgres)

**Selesai kalau:** alert kekirim, proyeksi masuk akal → `v0.2-finops`. (ADR-0003)

## Fase 3: Migrasi ke BigQuery (minggu 5–6)
- [x] Pipeline jalan di target `bq`. Sandbox menolak MERGE, jadi `fct_shipment` otomatis `table` di BigQuery
- [x] Script rekonsiliasi Postgres vs BigQuery (`include/migration/reconcile.py`): semua baris & kolom gold harus identik
- [x] Rekonsiliasi jadi task di DAG (`DWH_TARGETS=local,bq`), tiap task lolos `airflow tasks test`
- [x] Mode paralel dinyalakan 17 Des, run pertama lewat scheduler (dipicu manual) hijau 12/12
- [x] `docs/migration.md` + Pull Request

**Selesai kalau:** rekonsiliasi 100% cocok → `v0.3-bq-migration`. (ADR-0002)

## Fase 4: Optimasi BigQuery (minggu 7)
- [x] Partition `fct_shipment` by `order_date`, cluster by `route_id`, `customer_id`: opsional lewat var `bq_partition`,
  mati secara default karena sandbox menghapus partisi > 60 hari (ADR-0007)
- [x] Bytes scanned sebelum vs sesudah (`docs/bq-optimization.md`)
- [x] Waktu `dbt build` Postgres vs BigQuery
- [x] Tabel hasil di README

**Selesai kalau:** angka before/after jelas → `v0.4-bq-optimized`.

## Fase 5: Spark + Kafka (minggu 8–12)
Lihat `streaming/README.md` dan ADR-0005. Jalankan per profile compose biar RAM laptop kuat
(matikan Superset/Kafka saat nggak dipakai).

**5a. Spark batch: telemetri GPS (minggu 8–9)**
- [x] Generator telemetri: ping GPS tiap truk per 1 menit, histori 3–6 bulan (± 50–100 juta baris, Parquet, partisi per tanggal)
  (`generator/telemetry.py`: 1 ping tiap 10 detik (lebih rapat dari rencana), 30 truk, 18 Jun–21 Des = 187 partisi `dt`,
  48,4 juta ping, 463 MB Parquet di `data/telemetry/`; noise sinyal hilang / GPS loncat / odometer 0. Dicek 22 Des)
- [x] Service `spark` (profile `spark`, image resmi `apache/spark`, local mode) + job PySpark dipanggil dari Airflow
  (DAG `telemetry_daily` 05:00 WIB: generate telemetri → DockerOperator Spark `--check`, ADR-0008)
- [x] Job `telemetry_daily`: jarak tempuh, jam jalan vs idle, kecepatan rata-rata/maks, deteksi stop > 30 menit per truk per hari
  (`spark/telemetry_daily.py --check`: 5460 truk-hari, km & stop cocok semua, jam jalan ≤ 1 menit di 5419; output
  Parquet per `dt` di `data/telemetry_daily/`, 942 KB untuk 182 hari, rerun 1 tanggal tidak menyentuh tanggal lain)
- [x] Output Parquet → load job ke `bronze.raw_truck_daily` → dbt gold `fct_truck_utilization` (join `fct_shipment` ditunda, lihat "Utang data" di bawah)
  - [x] Bronze: `loader/load_telemetry.py` (teks + metadata, rentang tanggal = 1 load job), task per target di DAG `telemetry_daily`.
    Backfill 18 Jun–20 Des: 5580 baris di Postgres & BigQuery
  - [x] dbt silver `stg_truck_daily` (load terakhir per truk-hari) + gold `fct_truck_utilization` (telemetri + `dim_truck`).
    Dibangun oleh `dbt build` DAG `logistics_medallion` 06:00, setelah `telemetry_daily` 05:00. Test `assert_truck_hours_valid`
    menangkap idle negatif di 141 truk-hari → bug `trip_hours` di Spark diperbaiki, semua tanggal diproses ulang
- [x] Hitung dulu ukuran telemetri sebelum load ke BigQuery: jatah storage sandbox 10 GiB itu seumur hidup
  (ringkasan harian 186 hari = 1,07 MiB / ±2,1 MiB per tahun, taksiran 2 + panjang teks per STRING = angka BigQuery persis;
  storage sebelum load 28,7 MiB = 0,28%. Ping mentah tidak dimuat)
- [x] Benchmark & tulis hasil: Spark vs Postgres vs BigQuery untuk agregasi yang sama (waktu, bytes scanned)
  (`docs/benchmark-telemetry.md`: 7,76 juta ping, SQL sama, hasil identik. Postgres 51,0 dtk, Spark local[4] 23,9 dtk,
  BigQuery 3,2 dtk / 289 MiB. Dataset `bench` BigQuery dihapus setelahnya)
- [x] Tuning dasar: partition pruning, `repartition` vs `coalesce`, ukuran file output, broadcast join dim truk
  (`docs/benchmark-telemetry.md` bagian Tuning, `spark/tuning_telemetry.py`: pruning 27×, file kecil 29× lebih lambat dibaca,
  broadcast 2,1×, `coalesce(1)` +8% lebih lambat dari `repartition("dt")` di `telemetry_daily`)

**5b. Kafka + Spark Structured Streaming (minggu 10–12)**
- [x] Producer event GPS/status truk → topic `truck-events`
  (`streaming/producer.py` + `include/streaming/events.py`: ping bersih 5a diputar dipercepat, ±0,7% telat 1–5 mnt,
  ±0,3% telat 11–20 mnt, ±0,3% dobel; kunci jawaban di `data/streaming/answer_key/`. Key `truck_id`, partitioner murmur2
  supaya sama dengan client Java. Uji 21 Des 05–07: 21.647 event terkirim semua. Event status truk belum, cuma GPS_PING)
- [x] Spark Structured Streaming: baca Kafka, parsing JSON + schema, watermark 10 menit, window 5 menit per truk
  (`spark/stream_truck_events.py` + `spark/check_stream.py`. availableNow, 1000 pesan/batch, 21 Des 05–07: 630 window ditulis,
  0 kurang/lebih dari kunci jawaban, 143 event telat sedikit masuk semua, 47 dobel tidak terhitung. Dari 47 event telat banyak
  di window yang sudah ditulis, 11 dibuang watermark dan 36 lolos: watermark baru naik di akhir batch, dan 1 batch ±5,5 mnt simulasi)
- [x] Sink micro-batch Parquet (`trigger(processingTime='5 minutes')`) + checkpoint → landing → load job ke `bronze.raw_truck_events`
  (nama akhir `bronze.raw_truck_window_5m`, karena yang disimpan window 5 menit, bukan event mentah. `loader/load_truck_windows.py`
  baca daftar file dari `_spark_metadata`, incremental per `_source_file`, 1 load job per run)
- [x] Model gold: posisi terakhir truk, alert truk berhenti lama, SLA keterlambatan
  - [x] `mart_truck_live_status`: posisi terakhir + MOVING / STOPPED / STOPPED_LONG (≥ 30 mnt) / PARKED. Dicek ke generator
    (T006 sampai Merak 05:28:50 → dulu STOPPED_LONG 75 mnt, sejak 22 Des `ARRIVED`)
  - [x] SLA keterlambatan (22 Des): seed `route_sla` = p90 transit Sep–Okt per rute, `fct_shipment.is_late`;
    periode uji Nov–Des telat 7,6% (kalibrasi 7,5%). `mart_truck_live_status` + `sla_status`
    (ON_TRACK/AT_RISK/LATE/ARRIVED/NO_LOAD) dan status `ARRIVED` dari posisi (seed `city_coords`). Detail `docs/sla.md`
- [x] Uji exactly-once sederhana: matikan job di tengah, nyalakan lagi dari checkpoint, data nggak dobel
  (22 Des: `docker kill` tepat saat `offsets/8` ada tapi `commits/8` belum → 4 file yatim di folder, tidak tercatat di log.
  Restart mengulang batch 8 dengan offset sama. Tanpa sengaja juga 2 job di 1 checkpoint: Spark menolak satu dengan
  `CONCURRENT_STREAM_LOG_UPDATE`. Hasil: 630 window, 0 kurang/lebih dari kunci jawaban; bronze cuma memuat 44 file sah;
  silver 630 baris)
- [x] Dampak ke counter FinOps (jumlah load job & bytes naik)
  (counter + laporan Telegram sekarang menghitung load job & query yang kena minimum 10 MB. 1 siklus stream di BQ
  baca 0,36 MiB tapi ditagih 110 MiB → tiap 15 mnt = ±30 % kuota/bulan. Aturan: maksimal per jam, lewati dbt kalau
  tidak ada file baru. Detail di `docs/finops.md`)
- [x] DAG load stream per jam (aturan FinOps di atas)
  (22 Des: `truck_stream_hourly`, menit 45. Loader pakai state lokal per target → jam tanpa file baru tidak bertanya ke
  bronze (0 query BigQuery); ShortCircuit melewati dbt kalau 0 baris. 3 unit test, termasuk state yang ketinggalan
  (bronze tetap sumber kebenaran). `airflow tasks test`: run 1 cek bronze sekali, run 2 "bronze tidak dicek";
  `dbt build --select stg_truck_window_5m+` 11/11 di local & bq. Run terjadwal pertama setelah unpause: sukses, load 2 target
  sukses, dbt 2 target di-skip. Keputusan Audra: DAG di-pause lagi, dinyalakan saat stream dipakai)

**Selesai kalau:** batch telemetri + stream jalan end-to-end, benchmark tertulis → `v0.5-spark-streaming`.

**Utang data (keputusan 21 Des 2026) → lunas 22 Des 2026** (branch `fix-generator-consistency`): generator shipment
sekarang mengikuti telemetri. Shipment hanya ada di perjalanan arah berangkat truk itu (rute & jam angkut/sampai = GPS),
total berat ≤ kapasitas, biaya perjalanan dibagi per porsi berat, arah pulang jalan kosong. Telemetri tidak berubah
(Parquet hasil generate ulang identik dengan yang lama). Cek Sep–21 Des: 0 shipment di truk libur (dulu 491 truk-hari),
0 beda rute/jam, 0 lewat kapasitas. Revenue juga dibagi per porsi berat (tarif per trip), jadi margin
tetap ±35% (generator lama 33%; versi pertama yang lupa membagi revenue sempat 67%). Volume turun dari ±200 ke ±29 shipment/hari (keputusan Audra: opsi A, pulang kosong).
`fct_truck_utilization` sekarang punya `shipments`, `load_kg`, `load_factor`, `empty_km`, `revenue`, `direct_margin`
(test `assert_shipments_match_telemetry`). Bronze `raw_shipments` di-reset & di-backfill ulang di kedua target;
reconcile 9 tabel 0 beda; fingerprint sama setelah re-run batch dan setelah full-refresh.

## Fase 6: Full GCP serverless (minggu 13–16)
Persiapan (masih gratis, sebelum daftar trial):
- [x] `Dockerfile` job (generator + loader + dbt), test jalan lokal
  (`job/Dockerfile`, entrypoint `python -m job.run generate|load|dbt`, user non-root, `.dockerignore` menolak
  `keys/` `.env` `data/`. 22 Des: batch 21 Des lewat image → Postgres 84/84, fingerprint gold sama; → BigQuery
  dengan `DBT_BQ_METHOD=oauth` (ADC, tanpa path key) 84/84, reconcile 0 beda. Image 1,17 GB, terkompresi 231 MB:
  muat di jatah gratis Artifact Registry 0,5 GB, tapi cuma 2 versi → hapus image lama tiap push)
- [x] `infra/` Terraform: GCS bucket landing, dataset BigQuery, Artifact Registry, Cloud Run Jobs,
      Cloud Scheduler, Workflows, service account + IAM minimal, budget alert
  (22 Des: ditulis, `terraform fmt` + `validate` lolos lokal dan di CI job `infra` (PR #10), **belum pernah di-apply**.
  us-central1, bucket hapus otomatis 30 hari, Artifact Registry simpan 2 versi (jatah 0,5 GB), 3 SA per peran,
  workflow menghitung tanggal batch sekali untuk 3 langkah, dbt pakai selector `daily_batch` (tanpa turunan
  telemetri/stream sampai bronze-nya ada di cloud), budget USD 1. Satu binding (`run.viewer` untuk polling
  operasi) masih dugaan, lihat `infra/README.md`)
- [x] Loader: tambah mode load dari GCS (`load_table_from_uri`)
  (22 Des, `job/landing.py`: `--landing gs://bucket/prefix`. Bukan `load_table_from_uri`: file diunduh ke folder
  sementara lalu lewat loader biasa, karena load dari URI tidak bisa menambah kolom metadata bronze (ADR-0001).
  Dites dengan emulator `fake-gcs-server`: generate & load di 2 container terpisah → fingerprint gold sama)

Eksekusi (Free Trial):
- [x] Daftar Free Trial, `terraform apply`
  (29 Des: project baru `logistics-medallion-<tanggal>-<acak>`, 30 resource. Dua jebakan: API Cloud Resource Manager
  harus di-enable manual sebelum `plan`, dan budget harus pakai mata uang billing account (IDR), lihat `infra/README.md`)
- [x] Workflows: generate → load → dbt build, dijadwal harian
  (29 Des: run manual batch 28 Des sukses 5 menit 26 detik, gold 7 tabel; scheduler 06:00 WIB dinyalakan)
- [x] Ganti Kafka lokal → **Pub/Sub** (topic + subscription pull, micro-batch tetap)
  (29 Des: Spark tidak punya source untuk Pub/Sub standar dan connector Pub/Sub Lite sudah dimatikan, jadi
  `stream-pull` menjembatani ke NDJSON di GCS (1000 event per file, urut jam kirim, ack setelah upload), lalu
  skrip streaming yang sama membaca file itu di Dataproc Serverless (`--source files`, 1 file = 1 micro-batch).
  Workflow `stream-demo` manual. 21 Des 05:00–07:00: 630 window seperti Kafka; ping 18.888 vs 18.894 karena event
  telat > 10 menit yang dibuang watermark 12 vs 11 dari 47 (batas micro-batch beda), keduanya dalam batas kunci
  jawaban. Batch Spark 1.540 DCU-detik, ±$0,03)
- [x] Job Spark telemetri → **Dataproc Serverless** (bayar per batch, data di GCS, output ke BigQuery via spark-bigquery connector). Jalankan beberapa kali buat demo + catat biaya per run
  (29 Des: output tetap Parquet di GCS lalu `telemetry-load` di Cloud Run, bukan spark-bigquery connector, supaya
  bronze tetap dapat kolom metadata ADR-0001 dan skripnya sama persis dengan versi laptop. Batch 28 Des: `CEK LOLOS`
  30/30, `fct_truck_utilization` cloud = Postgres laptop (30 truk, 9.370 km, 171,19 jam jalan). Satu batch 1.256
  DCU-detik + 79.500 GB-detik shuffle, ±$0,02 dari kredit. Kuota trial 12 vCPU = ukuran minimum batch. Workflows
  belum punya connector Dataproc Batches → REST API + polling)
- [x] Auth via service account bawaan Cloud Run (tanpa file key)
  (3 SA per peran: job, workflow, scheduler; `run.viewer` untuk polling terbukti cukup)
- [-] ~~Looker Studio dari dataset `gold`~~ dilewati (29 Des, keputusan Audra): chart harus disusun manual di UI,
  tidak bisa dibangun ulang dari repo; dashboard tetap Superset (`bi/bootstrap.py`)
- [ ] (Opsional, singkat) Coba Composer → catat biaya/jam → hapus
- [ ] Rekam demo, screenshot, `terraform destroy`

**Selesai kalau:** pipeline harian jalan full di GCP + bisa dibangun ulang dari `terraform apply` → `v0.6-gcp`. (ADR-0004)

## Fase 7: Production-grade (berjalan paralel, finalisasi minggu 17–19)
Sudah terbukti (CI GitHub hijau sejak 14 Des, kecuali yang ditandai):
- [x] GitHub Actions CI: unit test, dbt build + test, freshness, incremental run
- [x] Unit test generator & loader (`pytest`, 9 test)
- [x] Idempotency check: re-run batch yang sama → fingerprint gold identik (lokal + CI)
- [x] Incremental = full rebuild (lokal via `--full-refresh`; step CI sejak 22 Des, lihat Sisa)
- [x] `dbt source freshness` di bronze (lokal + CI)
- [x] ADR 0001–0006 ditulis
- [x] `sqlfluff` lint jalan di CI (belum blocking; run pertama: 49 pelanggaran di 8 model, 35 di antaranya LT01 spasi)

Sisa:
- [x] Rapikan lint → jadikan step CI blocking
  (22 Des: 128 pelanggaran di 15 model → 0. Aturan "alias rata kolom" dilepas (model separuh rata, separuh tidak; gaya
  dbt Labs tidak meratakan). `sqlfluff fix` sekaligus ternyata **merusak Jinja** (macro `dbt.datediff` jadi dobel di
  `is_late`), jadi fix dijalankan per aturan dan tiap file dicek blok Jinja-nya tetap sama. Bukti: SQL hasil compile cuma
  beda di 3 model yang memang diubah, fingerprint gold Postgres sama setelah build & full-refresh, BigQuery 84/84 +
  rekonsiliasi 9 tabel 0 beda. Sisa pengecualian: `year/quarter/month` (nama kolom dipakai dashboard) dan 4 baris
  `noqa: LT05` yang panjang karena hasil render macro)
- [x] dbt **model contracts** di gold (kolom + tipe dikunci), uji skenario source nambah kolom / ganti tipe
  (22 Des: `+contract: enforced` untuk semua gold, 102 kolom di `_gold.yml` pakai alias generik (`string`, `integer`,
  `timestamp`, `numeric`) yang diterjemahkan dbt per engine; dicek dengan tipe salah sengaja → ditolak di Postgres dan
  BigQuery, tabel lama tidak tersentuh. Ketemu beda tipe antar engine yang selama ini tersembunyi: `count(*)` = `bigint`
  dan selisih menit `datediff` = `double precision` di Postgres, `INT64` di BigQuery → 6 kolom di-cast ke integer,
  nilai sama persis (EXCEPT 0 baris dua arah). Skenario: silver nambah kolom → gold aman (kolom dipilih eksplisit);
  silver ganti `capacity_ton` jadi teks → `dim_truck` ditolak `TEXT vs DECIMAL`; gold nambah kolom tanpa update
  contract → ditolak `missing in contract`. `fct_shipment` pakai `on_schema_change='append_new_columns'`: `'fail'`
  bikin tiap run incremental gagal karena `numeric(28,6)` dianggap beda dengan `numeric`.
  Postgres 84/84 (2× incremental + full-refresh, fingerprint sama), BigQuery 84/84, rekonsiliasi 9 tabel 0 beda)
- [x] Step CI "incremental vs full rebuild harus identik"
  (22 Des: batch hari ke-2 di-rerun SETELAH hari ke-4, build incremental, fingerprint, lalu `--full-refresh`, fingerprint,
  `diff`. Kasus ini lebih keras dari idempotency hari ke-4. Dicoba dulu di laptop dengan rerun 19 Des setelah 21 Des:
  sama, fingerprint tetap `a616b03d9dea`)
- [x] Observability: SLA per tabel, alert Telegram kalau freshness `warn`/`error`, metrik run DAG ke Prometheus/Grafana
  (22 Des, sebagian: **alert Telegram freshness selesai.** Task `source_freshness` → `freshness_alert` per target di DAG
  `logistics_medallion`; logika di `include/monitoring/freshness.py` (3 unit test), bot & token yang sama dengan laporan
  biaya. Stream manual diberi `meta: {alert: false}` supaya alert nggak bunyi tiap hari. Dicoba lewat
  `airflow tasks test` di local & bq: semua segar, tidak ada pesan. Biaya BigQuery: 6 query `max(_loaded_at)` per hari,
  taksiran ±60 MB ditagih/hari karena minimum 10 MB per tabel.
  **Metrik DAG ke Prometheus/Grafana selesai:** profile compose `monitoring` (statsd-exporter v0.27.1, Prometheus v2.54.1
  retensi 7 hari, Grafana 11.2.0), mapping regex supaya task di TaskGroup (`bq.dbt_build`) tetap jadi label `task_id`,
  dashboard `monitoring/grafana/dashboards/airflow.json` di-provision. Default mati (`AIRFLOW_STATSD_ON=false`).
  Dicoba dengan 2 run `truck_stream_hourly`: label dag_id/task_id/state kebaca benar, task sukses 4, gagal 0.
  Lalu re-run batch 21 Des lewat `clear`: 16 task sukses (freshness local & bq "semua source segar", reconcile 9 tabel 0 beda),
  dashboard: run 2,6 menit, task terlama `bq.dbt_build` 1,3 menit.
  **SLA data per tabel selesai:** gold siap sebelum 06:30 WIB (`meta.data_sla` di folder gold), task `table_sla` menilai
  `run_results.json` dbt build (GAGAL/TELAT/TIDAK_DIBANGUN), alert Telegram, 0 byte BigQuery, 5 unit test. Rerun/backfill
  > 24 jam dilewati. Kontradiksi "streaming ≤ 10 menit" di arsitektur dibetulkan (Parquet ±20 menit, mart live ±80 menit).
  Tabel & celah (scheduler mati) di `docs/sla.md`.
  23 Des, run nyata pertama: laptop mati pagi, semua DAG menyusul 09:00 → `table_sla` benar lapor TELAT, tapi dbt
  keduluan telemetri dan utilisasi 22 Des hilang tanpa alert. Ditambah sensor `wait_telemetry` + test
  `assert_utilization_covers_latest_batch`; CI kini membuat telemetri 4 hari)
- [ ] Silver incremental by `_batch_date` (biar nggak scan bronze penuh, lihat ADR-0001)
  (22 Des: **diukur, ditunda.** Filter tidak mengurangi bytes BigQuery maupun buffer Postgres selama bronze tidak
  dipartisi; angka & syarat di ADR-0001. Dikerjakan setelah ada billing + partition)
- [x] Prosedur backfill terdokumentasi (`docs/runbook.md`): backfill, re-run, rollback
  (22 Des: dari kejadian nyata: jebakan trigger manual vs logical date, reset bronze saat generator berubah,
  rerun batch lama tanpa full-refresh, rollback mode paralel, pemulihan checkpoint streaming)
- [x] `dbt docs generate` → publish ke GitHub Pages (lineage graph)
  (22 Des: job `pages` di CI, hanya setelah pipeline `main` hijau; docs dari DB CI target lokal, jadi halaman publik
  tidak memuat project ID GCP. Hasil generate lokal dicek: 0 project ID, 0 path key, 0 email)

- [x] Update `docs/architecture/` (status, diagram final) + isi bagian Retrospective
  (23 Des: status per versi, retrospektif dengan angka (BigQuery Des 17,90 GiB / 1,75%, 1.492 dari 1.782 query kena
  minimum 10 MB), keputusan tepat, yang meleset, pelajaran, sisa. ADR-0005 jadi Accepted dengan bukti benchmark.
  Bagian Fase 6 ditambah setelah eksekusi di GCP)
- [x] Gambar "evolusi arsitektur v0 → v1" satu halaman (bahan post #14): `docs/img/evolusi.png`, dari Mermaid di
  `docs/architecture/README.md` bagian 8

**Selesai kalau:** semua step CI blocking & hijau, runbook ada, retrospective tertulis → `v1.0`.

---

## Rencana post LinkedIn

| # | Topik | Setelah |
|---|---|---|
| 1 | Kickoff + arsitektur, dari laptop sampai cloud | Fase 0 |
| 2 | Generator data logistik yang sengaja "kotor" | Fase 1 |
| 3 | Silver layer & data quality | Fase 1 |
| 4 | Gold layer + dashboard | Fase 1 |
| 5 | FinOps: counter & proyeksi biaya sebelum migrasi | Fase 2 |
| 6 | Migrasi ke BigQuery: yang berubah vs nggak | Fase 3 |
| 7 | Validasi migrasi: rekonsiliasi angka | Fase 3 |
| 8 | Optimasi: partition/cluster, bytes before vs after | Fase 4 |
| 9 | Spark: kapan perlu Spark, kapan cukup SQL (benchmark telemetri) | Fase 5a |
| 10 | Kafka + Spark Structured Streaming: watermark & checkpoint | Fase 5b |
| 11 | Full GCP pakai Terraform dengan budget Rp0 | Fase 6 |
| 12 | Composer vs Cloud Run, Spark lokal vs Dataproc Serverless | Fase 6 |
| 13 | Production-grade: CI, idempotency, contracts, ADR | Fase 7 |
| 14 | Architecture retrospective: evolusi v0 → v1, trade-off, apa yang bakal diubah | Akhir Fase 7 |

Versi ringkas (9 post): 1+2, 3+4, 5, 6+7, 8, 9+10, 11+12, 13, 14.

**Sudut pandang arsitektur di tiap post:** selipkan 1 paragraf "Keputusan & trade-off" dari ADR terkait,
plus diagram fase dari `docs/architecture/`.

## Risiko & mitigasi
| Risiko | Mitigasi |
|---|---|
| Sandbox nolak DML (MERGE) | Bronze append-only; `fct_materialization: table` |
| Table expire 60 hari | Semua bisa di-rebuild dari generator + dbt |
| Jatah query 1 TiB/bulan habis | Guard dry-run, `maximum_bytes_billed`, alert Telegram |
| Jatah storage sandbox 10 GiB habis (seumur hidup, nggak balik walau data dihapus) | Counter storage, data besar diagregasi dulu di Spark sebelum load |
| Kredit trial habis / ketagih | Nggak pernah upgrade, no resource 24 jam, budget alert, `terraform destroy` |
| 90 hari trial kebuang | Daftar trial setelah persiapan Fase 6 selesai |
| Data mirip data kantor | Semua data & nama dari generator, murni fiktif |
| RAM laptop nggak kuat (Airflow + Spark + Kafka) | Profile compose terpisah, Spark local mode, driver memory dibatasi, data dikecilin dulu |
| Dataproc ngabisin kredit | Dataproc Serverless (bukan cluster), jalan beberapa kali aja, cek biaya per run |
| Waktu habis buat kerjaan utama | 5b opsional; tiap fase punya tag yang udah bisa dipamerin |

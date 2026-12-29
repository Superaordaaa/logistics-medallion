# logistics-medallion

![ci](https://github.com/Superaordaaa/logistics-medallion/actions/workflows/ci.yml/badge.svg)

Pipeline batch logistik end-to-end dengan arsitektur medallion: data truk dan shipment digenerate tiap hari (sengaja kotor),
dibersihkan bertahap dengan dbt, lalu jadi dashboard margin per rute dan customer. Dibangun bertahap dari laptop ke cloud
dengan budget **Rp0**.

> Semua data **fiktif**, dibuat oleh generator di repo ini.

![Dashboard Direct Margin di Superset](docs/img/superset_direct_margin.png)
*Screenshot 22 Des 2026. Late rate = waktu tempuh melewati target SLA rute (p90 historis, [docs/sla.md](docs/sla.md)).*

**Stack:** Python · Airflow 2.10 · dbt 1.9 · Postgres 16 · BigQuery · Spark 3.5 · Kafka 3.8 · Superset 4.1 · Docker Compose · Prometheus · Grafana · GitHub Actions · Terraform · GCP (Cloud Run Jobs, Workflows, Cloud Scheduler, Dataproc Serverless, Pub/Sub, GCS)

| Fase | Isi | Status |
|---|---|---|
| 1 | Medallion lokal di Postgres + dashboard | ✅ Selesai |
| 2 | FinOps: guard, counter, dan laporan biaya BigQuery | ✅ Selesai |
| 3 | Migrasi ke BigQuery, hasil dicocokkan dengan Postgres | ✅ Selesai |
| 4 | Optimasi BigQuery: partition/cluster diukur | ✅ Selesai |
| 5 | Spark batch (telemetri GPS) + Kafka & Structured Streaming | ✅ Selesai |
| 6 | Full GCP serverless (Cloud Run Jobs, Workflows, Dataproc Serverless, Pub/Sub, Terraform) | ✅ Jalan di GCP sejak 29 Des (Free Trial), dibangun dari `terraform apply`. Sisa: `destroy` + tag `v0.6-gcp` |
| 7 | Production-grade: contracts, lint blocking, runbook, dbt docs publik, alert freshness, SLA per tabel, metrik Grafana | ✅ Selesai (silver incremental ditunda, ADR-0001) |

Detail tiap fase: [docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md)

## Arsitektur

![Arsitektur pipeline saat ini](docs/img/arsitektur.png)

Airflow menjalankan semuanya tiap hari: Spark telemetri jam 05:00, pipeline jam 06:00, laporan biaya jam 07:00 WIB.
Streaming (Kafka → Spark) dinyalakan manual; hasilnya dimuat DAG `truck_stream_hourly` tiap jam, dan dbt di-skip kalau tidak ada file baru
(DAG ini di-pause saat stream tidak dipakai). Setelah tiap build, `dbt source freshness` dicek; kalau bronze telat
(warn/error), alert masuk Telegram. Task `table_sla` mengecek janji per tabel: semua tabel gold siap sebelum 06:30 WIB
([SLA data per tabel](docs/sla.md#sla-data-per-tabel)), dinilai dari hasil `dbt build` tanpa query ke warehouse. `dbt_build` menunggu telemetri batch yang sama (sensor
`wait_telemetry`), karena 23 Des dua DAG pernah menyusul barengan dan dbt keduluan.
Pipeline yang sama bisa jalan di Postgres dan BigQuery. Default repo ini Postgres saja; mode paralel dinyalakan lewat `DWH_TARGETS`.
Diagram lengkap per fase ada di [docs/architecture/](docs/architecture/), alasan di balik tiap keputusan ada di [docs/adr/](docs/adr/).

## Hasil

### Orkestrasi: 22 run harian, semuanya sukses (per 22 Des 2026)

![Grid run DAG logistics_medallion di Airflow](docs/img/airflow_grid.png)

![Daftar DAG di Airflow](docs/img/airflow_dags.png)

### Transformasi: lineage dbt dari bronze sampai mart

![Lineage model dbt](docs/img/dbt_lineage.png)

Warna per layer: coklat = bronze, abu-biru = silver, ungu = seed, kuning = dimensi, oranye = fakta, hijau = mart.
Gambar ini dibuat dari `manifest.json` oleh `scripts/lineage_mermaid.py`, tanpa node test.

Versi interaktif (lineage, deskripsi, test per kolom): **[superaordaaa.github.io/logistics-medallion](https://superaordaaa.github.io/logistics-medallion/)**, dibangun ulang tiap push ke `main`.

- **SCD2 customer** dibangun dari riwayat bronze, dan mart memakai segment/tier yang berlaku saat order ([ADR-0006](docs/adr/0006-scd2-from-bronze-history.md)).
- Bronze 13.457 baris shipment di Postgres (termasuk batch yang di-rerun) → silver 3.317 baris, karena tiap shipment dikirim ulang dengan status terbaru (1 Sep–21 Des 2026).
- **Contract** di semua model gold: nama dan tipe 102 kolom dikunci, satu deklarasi untuk Postgres dan BigQuery. Perubahan tipe dari hulu ditolak sebelum tabel tersentuh.
- Shipment mengikuti GPS: cuma ada di perjalanan berangkat truk itu, muatan ≤ kapasitas, biaya perjalanan dibagi per porsi berat. Arah pulang jalan kosong, jadi `empty_km` = 50% km.

### Kinerja per rute

![Tabel kinerja per rute](docs/img/superset_rute.png)

Margin %, late rate, dan rata-rata transit dihitung `SUM(...)/SUM(...)`, bukan rata-rata dari rasio per baris
(yang hasilnya salah begitu di-group per segment atau rute). Mart hanya menghitung shipment `DELIVERED`, jadi 1–2 hari terakhir di
grafik harian selalu lebih rendah dan naik sendiri setelah batch berikutnya masuk.

### FinOps: biaya BigQuery dipantau sebelum migrasi

![Dashboard FinOps BigQuery](docs/img/superset_finops.png)

| Alur `bq_cost_monitor` | Laporan harian di Telegram |
|---|---|
| ![DAG bq_cost_monitor](docs/img/airflow_cost_graph.png) | ![Laporan Telegram](docs/img/telegram_laporan.png) |

Query lewat guard harus lolos dry-run dulu. Contoh hasil saat diberi query besar ke dataset publik:

```
Query ditolak: perkiraan 2.41 TiB, batas 953.67 MiB
```

Dashboard-nya membaca salinan di Postgres, jadi membukanya nggak memakan kuota. Angka di gambar masih dari counter dan tes.
Cara kerja dan setup: [docs/finops.md](docs/finops.md) · [ADR-0003](docs/adr/0003-finops-before-migration.md)

### Migrasi: Postgres dan BigQuery dicocokkan baris per baris

```
cocok gold.dim_customer: Postgres 40 baris, BigQuery 40 baris, 0 perbedaan
cocok gold.dim_customer_history: Postgres 45 baris, BigQuery 45 baris, 0 perbedaan
cocok gold.dim_date: Postgres 730 baris, BigQuery 730 baris, 0 perbedaan
cocok gold.dim_route: Postgres 8 baris, BigQuery 8 baris, 0 perbedaan
cocok gold.dim_truck: Postgres 30 baris, BigQuery 30 baris, 0 perbedaan
cocok gold.fct_shipment: Postgres 3317 baris, BigQuery 3317 baris, 0 perbedaan
cocok gold.mart_direct_margin_daily: Postgres 2764 baris, BigQuery 2764 baris, 0 perbedaan
cocok gold.fct_truck_utilization: Postgres 5610 baris, BigQuery 5610 baris, 0 perbedaan
cocok gold.mart_truck_live_status: Postgres 30 baris, BigQuery 30 baris, 0 perbedaan
```

Dicek 22 Des 2026 untuk 112 batch (1 Sep–21 Des), semua kolom kecuali waktu load. Yang berubah, yang ketemu di jalan, dan biayanya:
[docs/migration.md](docs/migration.md)

### Optimasi: partition hemat 94% bytes, tapi menghapus 45% data

| `fct_shipment` di BigQuery sandbox | Baris tersisa | Bytes dibaca (query 7 hari) | Ditagih |
|---|---|---|---|
| Tanpa partition | 21.742 | 521.808 | 10 MiB |
| Partition per hari + cluster | 11.858 | 32.568 | 10 MiB |

Sandbox menghapus partisi yang tanggalnya lebih dari 60 hari, tanpa error. Jadi partition dimatikan secara default, dan ada test
yang menggagalkan build kalau baris hilang. Angka lengkap: [docs/bq-optimization.md](docs/bq-optimization.md) ·
[ADR-0007](docs/adr/0007-no-partition-in-sandbox.md)

### Spark: telemetri GPS 48 juta ping, kapan perlu Spark

Generator telemetri bikin 1 ping tiap 10 detik untuk 30 truk (48,4 juta ping, 18 Jun–21 Des, Parquet per tanggal).
Agregasi yang sama untuk 30 hari (7,76 juta ping), hasil ketiganya identik:

| Engine | Median | Catatan |
|---|---|---|
| Postgres 16 | 51,0 dtk | baca seluruh tabel (row store) |
| Spark local[4] | 23,9 dtk | partition pruning per `dt=`, kolom yang dipakai saja |
| BigQuery | 3,2 dtk | 289 MiB dibaca |

Spark dipakai hanya untuk telemetri besar dan streaming; shipment tetap dbt ([ADR-0005](docs/adr/0005-spark-scope.md)).
Detail + eksperimen tuning: [docs/benchmark-telemetry.md](docs/benchmark-telemetry.md)

### Streaming: Kafka → Spark Structured Streaming, exactly-once diuji

Event truk masuk Kafka, Spark menghitung window 5 menit dengan watermark, hasilnya Parquet → bronze → `mart_truck_live_status`.
Job sengaja di-`docker kill` di tengah batch: restart mengulang batch yang sama dengan offset Kafka yang sama persis,
hasil akhir cocok dengan kunci jawaban (630 window, 0 kurang/lebih), dan 4 file yatim dari batch yang gagal tidak ikut dimuat.
Detail: [streaming/README.md](streaming/README.md)

### GCP: pipeline yang sama, serverless, dari `terraform apply`

```
Cloud Scheduler (06:00 & 18:00 WIB) → Workflows → Cloud Run Jobs: generate → load → telemetry-generate
                                                 → Dataproc Serverless (Spark telemetry_daily) → telemetry-load → dbt build → BigQuery
stream-demo (manual):  Pub/Sub → NDJSON di GCS → Spark Structured Streaming di Dataproc Serverless → bronze → dbt
```

Kode generator, loader, dbt, dan skrip Spark-nya **sama persis** dengan versi laptop; yang berganti cuma orkestrator
(Airflow → Workflows) dan tempat jalannya. Semua resource (32 blok Terraform: bucket, Artifact Registry, Cloud Run Job,
2 workflow, scheduler, subnet Dataproc, topic + subscription, service account per peran, budget alert) ada di
[`infra/`](infra/README.md).

| Run (29 Des 2026) | Durasi | Hasil |
|---|---|---|
| Batch harian pertama (batch 28 Des) | 5 m 26 d | bronze → gold BigQuery, `fct_shipment` 122 baris |
| Batch harian + Spark di Dataproc | 10 m 40 d | `CEK LOLOS` 30/30 truk-hari; `fct_truck_utilization` 28 Des **identik** dengan Postgres laptop (30 truk, 9.370 km, 171,19 jam jalan) |
| Demo stream Pub/Sub (21 Des 05:00–07:00) | 11 m 44 d | 21.647 event → **630 window**, sama dengan run Kafka di laptop |

- Spark tidak punya source untuk Pub/Sub standar, jadi pesan dijembatani ke file NDJSON di GCS, dengan ack setelah
  upload. Skrip streaming yang sama membacanya satu file per micro-batch ([streaming/README.md](streaming/README.md#fase-6-cloud-pubsub--gcs--spark-structured-streaming-di-dataproc-serverless)).
- Workflows belum punya connector Dataproc Batches, jadi batch Spark dipanggil lewat REST API + polling.
- Biaya per batch Spark ±$0,02–0,03, dipotong dari kredit Free Trial. Budget alert menghitung pemakaian kotor
  (sebelum kredit), jadi tetap bunyi walau tagihan masih Rp0.
- Dashboard tetap Superset; Looker Studio dilewati.

### CI: tiap push dites dari nol

<img src="docs/img/ci_pipeline.png" alt="Step CI di GitHub Actions" width="640">

Unit test → load 3 hari → dbt build + test → freshness → incremental → **idempotency check**: batch yang sama dijalankan ulang,
dan fingerprint gold harus identik; batch lama yang di-rerun setelah batch baru juga harus sama dengan bangun ulang penuh. Ada juga 1 jam streaming Kafka → Spark → bronze, dan `terraform validate` untuk `infra/`.
SQL lint (`sqlfluff`) blocking: model yang nggak rapi bikin CI merah.

## Retrospektif

![Evolusi arsitektur v0 → v1](docs/img/evolusi.png)

Ringkasnya (lengkap dengan angka di [docs/architecture](docs/architecture/README.md#8-retrospective)):
- **Tepat:** bronze append-only bikin rerun & backfill aman; satu codebase dbt untuk dua engine, dicocokkan tiap hari;
  FinOps dibangun duluan, jadi ketahuan 1.492 dari 1.782 query BigQuery bulan ini ditagih minimum 10 MB.
- **Meleset:** generator shipment awalnya tidak nyambung dengan GPS; target "streaming ≤ 10 menit" ditulis sebelum
  diukur; urutan antar DAG diserahkan ke jam jadwal sampai utilisasi sehari hilang tanpa alert (23 Des).
- **Pelajaran:** di BigQuery data kecil, yang mahal jumlah query, bukan byte; alert harus menilai isi data, bukan cuma
  status run.

## Data kotor yang sengaja dibuat
| Masalah | Ditangani di |
|---|---|
| Shipment D-3..D dikirim ulang dengan status terbaru | `stg_shipments`: ambil `status_updated_at` terakhir |
| ~1% baris duplikat persis | `row_number()` dedupe |
| `delivered`, ` DELIVERED ` | `upper(trim())` + test `accepted_values` |
| Kota `jakarta` / ` JAKARTA ` | `initcap(lower(trim()))` |
| `toll_cost` kosong | `fct_shipment`: fallback ke tarif tol standar rute |
| Customer ganti tier/kota/segment di tanggal tertentu | `dim_customer_history` (SCD2 dari riwayat bronze, ADR-0006); mart pakai tier saat order |

## Coba sendiri

```bash
cp .env.example .env            # DWH_TARGET=local
# Linux/WSL: ganti AIRFLOW_UID di .env dengan hasil `id -u`
docker compose up -d --build
```

- Airflow: http://localhost:8080 (admin/admin). Unpause `logistics_medallion`, nanti catchup jalan dari 1 Des.
- Postgres DWH dari host: `localhost:5433`, db `dwh`, user `dwh`/`dwh`.

**Dashboard Superset** (opsional, nambah ±1 GB RAM). Ganti `SUPERSET_SECRET_KEY` di `.env` dengan string acak, lalu:
```bash
docker compose --profile bi up -d --build superset   # http://localhost:8088 (admin/admin)
python bi/bootstrap.py                               # dashboard direct margin, butuh `requests`
python bi/bootstrap.py finops-bigquery               # dashboard biaya, setelah docs/finops.md diikuti
```
Dashboard dibuat lewat REST API dan aman dijalankan ulang, jadi bisa dibikin ulang dari repo, bukan hasil klik manual.

**Metrik Airflow di Grafana** (opsional, ±200 MB RAM). Airflow kirim StatsD → `statsd-exporter` → Prometheus → Grafana.
Datasource dan dashboard di-provision dari `monitoring/`, jadi tidak ada klik manual:
```bash
docker compose --profile monitoring up -d            # Grafana http://localhost:3000 (admin/admin), Prometheus :9090
# di .env: AIRFLOW_STATSD_ON=true, lalu
docker compose up -d airflow-scheduler airflow-webserver
```
Isinya: heartbeat scheduler, import error, jumlah task sukses/gagal, durasi rata-rata per DAG dan per task.

![Dashboard Grafana metrik Airflow](docs/img/grafana_airflow.png)

<details>
<summary><b>Perintah lain: backfill, dbt manual, unit test</b></summary>

Re-run, backfill, dan rollback lengkap dengan jebakannya: [docs/runbook.md](docs/runbook.md)

```bash
# unit test
pip install -r requirements-dev.txt && pytest -q

# backfill bronze dari dalam container
docker compose exec airflow-scheduler python /opt/airflow/scripts/run_local_batch.py \
  --start 2026-09-01 --end 2026-11-30 --landing /opt/airflow/data/landing

# backfill dari host, tanpa Airflow
DWH_PG_HOST=localhost DWH_PG_PORT=5433 python scripts/run_local_batch.py --start 2026-09-01 --end 2026-11-30

# dbt manual
docker compose exec airflow-scheduler bash -c \
  "cd /opt/airflow/dbt/logistics_dwh && /opt/dbt_venv/bin/dbt build --profiles-dir . --target local"
```
</details>

<details>
<summary><b>Jalan paralel ke BigQuery sandbox</b></summary>

1. Siapkan project sandbox, service account, dan key lewat [docs/finops.md](docs/finops.md).
2. Ikuti empat langkah di [docs/migration.md](docs/migration.md): backfill, `dbt build`, rekonsiliasi, lalu `DWH_TARGETS=local,bq`.

Catatan sandbox:
- Tabel **expire 60 hari**, tapi semuanya bisa dibangun ulang dari generator + dbt.
- **Menolak DML**, jadi `fct_shipment` otomatis dibangun ulang penuh di BigQuery.
- Jatah storage 10 GiB berlaku seumur hidup, nggak balik walau data dihapus.
- `maximum_bytes_billed` 1 GB per query, buat jaga jatah 1 TiB/bulan.
</details>

## Kenapa SQL-nya bisa jalan di dua engine
Model cuma pakai fungsi yang ada di keduanya (`row_number`, `initcap`, `nullif`, `coalesce`)
dan dbt cross-db macro (`dbt.type_numeric()`, `dbt.datediff()`, `dbt.concat()`).
Helper casting ada di `macros/clean.sql`. Kalau nanti butuh fungsi spesifik engine,
bikin macro dengan `adapter.dispatch` (`postgres__xxx` / `bigquery__xxx`).

## Struktur

```
airflow/            Dockerfile (Airflow 2.10.5 + dbt di venv terpisah)
dags/               logistics_medallion, bq_cost_monitor, telemetry_daily (Spark via DockerOperator), truck_stream_hourly
include/generator/  data generator, deterministik per tanggal, sengaja ada data kotor; telemetri GPS
include/loader/     load CSV/Parquet ke bronze, Postgres (COPY) atau BigQuery (load job)
include/finops/     guard dry-run, counter, bot Telegram, salinan ke Postgres
include/monitoring/ alert Telegram: bronze telat (dbt source freshness), gold lewat SLA 06:30 (run_results dbt build)
include/migration/  backfill bronze ke BigQuery, rekonsiliasi dengan Postgres
include/job/        entrypoint image Cloud Run (generate | load | dbt), landing lokal atau GCS
dbt/logistics_dwh/  profiles.yml (target local & bq), macros portable, models silver/gold, seeds SLA
spark/              job PySpark: telemetry_daily, stream_truck_events, benchmark
streaming/          producer Kafka + catatan streaming
job/                Dockerfile image Fase 6
infra/              Terraform Fase 6 (di-apply 29 Des di project Free Trial)
sql/init/           bikin db `dwh` + schema bronze/silver/gold di Postgres
bi/                 Superset: Dockerfile, config, bootstrap.py (bikin dashboard via API)
monitoring/         statsd mapping, Prometheus, Grafana (datasource + dashboard di-provision)
tests/              pytest untuk generator, loader, FinOps, migrasi, dan job
docs/               rencana, arsitektur, ADR, baseline, FinOps, migrasi, SLA, benchmark
```

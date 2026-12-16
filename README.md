# logistics-medallion

![ci](https://github.com/Superaordaaa/logistics-medallion/actions/workflows/ci.yml/badge.svg)

Pipeline batch logistik end-to-end dengan arsitektur medallion: data truk dan shipment digenerate tiap hari (sengaja kotor),
dibersihkan bertahap dengan dbt, lalu jadi dashboard margin per rute dan customer. Dibangun bertahap dari laptop ke cloud
dengan budget **Rp0**.

> Semua data **fiktif**, dibuat oleh generator di repo ini.

![Dashboard Direct Margin di Superset](docs/img/superset_direct_margin.png)

**Stack:** Python · Airflow 2.10 · dbt 1.9 · Postgres 16 · BigQuery (sandbox) · Superset 4.1 · Docker Compose · GitHub Actions

| Fase | Isi | Status |
|---|---|---|
| 1 | Medallion lokal di Postgres + dashboard | ✅ Selesai |
| 2 | FinOps: guard, counter, dan laporan biaya BigQuery | ✅ Selesai |
| 3–4 | Migrasi ke BigQuery + optimasi partition/cluster | ⏳ Berikutnya |
| 5–7 | Spark & Kafka, GCP serverless, production-grade | 📋 Rencana |

Detail tiap fase: [docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md)

## Arsitektur

```mermaid
flowchart LR
    G[Generator Python] -->|CSV| L[(landing)]
    L -->|COPY| B[(bronze<br/>append-only)]
    B -->|dbt| S[(silver<br/>bersih + dedupe)]
    S -->|dbt| Gd[(gold<br/>fakta, dimensi, mart)]
    Gd --> SS[Superset]
    BQ[(BigQuery<br/>riwayat query)] --> U[(ops<br/>pemakaian harian)]
    U --> SS
    U --> T[Telegram]
```

Airflow menjalankan semuanya tiap hari: pipeline jam 06:00 WIB, laporan biaya jam 07:00 WIB.
Pipeline sekarang jalan di Postgres; BigQuery baru dipakai untuk pemantauan biaya, dan pipeline-nya pindah di Fase 3.
Diagram lengkap per fase ada di [docs/architecture/](docs/architecture/), alasan di balik tiap keputusan ada di [docs/adr/](docs/adr/).

## Hasil

### Orkestrasi: 15 run harian, semuanya sukses (per 16 Des 2026)

![Grid run DAG logistics_medallion di Airflow](docs/img/airflow_grid.png)

![Daftar DAG di Airflow](docs/img/airflow_dags.png)

### Transformasi: lineage dbt dari bronze sampai mart

![Lineage model dbt](docs/img/dbt_lineage.png)

- **SCD2 customer** dibangun dari riwayat bronze, dan mart memakai segment/tier yang berlaku saat order ([ADR-0006](docs/adr/0006-scd2-from-bronze-history.md)).
- Bronze 84.026 baris shipment → silver 21.202 baris, karena tiap shipment dikirim ulang dengan status terbaru ([baseline](docs/baseline.md), 14 Des 2026).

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

### CI: tiap push dites dari nol

<img src="docs/img/ci_pipeline.png" alt="Step CI di GitHub Actions" width="640">

Unit test → load 3 hari → dbt build + test → freshness → incremental → **idempotency check**: batch yang sama dijalankan ulang,
dan fingerprint gold harus identik. SQL lint sudah jalan tapi belum blocking.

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

<details>
<summary><b>Perintah lain: backfill, dbt manual, unit test</b></summary>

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
<summary><b>Target BigQuery sandbox (Fase 3, belum diuji untuk pipeline)</b></summary>

1. Siapkan project sandbox, service account, dan key lewat [docs/finops.md](docs/finops.md).
2. Di `.env`: `DWH_TARGET=bq`, isi `GCP_PROJECT_ID`, `BQ_LOCATION`.
3. `docker compose up -d` (biar env baru kebaca), terus clear/run ulang DAG.

Dataset `bronze` dibikin loader, `silver` & `gold` dibikin dbt. Catatan sandbox:
- Table/partition otomatis **expire 60 hari**. Semua bisa di-rebuild dari generator + dbt.
- Sandbox **menolak DML**, sedangkan `fct_shipment` incremental jadi MERGE di BigQuery. Pakai
  `dbt build --target bq --vars '{fct_materialization: table}'`
- Jatah storage 10 GiB berlaku seumur hidup, nggak balik walau data dihapus.
- `maximum_bytes_billed` di profiles = 1 GB per query, buat jaga jatah 1 TiB/bulan.
- Load job via `load_table_from_file` nggak butuh GCS dan nggak makan kuota query.
</details>

## Kenapa SQL-nya bisa jalan di dua engine
Model cuma pakai fungsi yang ada di keduanya (`row_number`, `initcap`, `nullif`, `coalesce`)
dan dbt cross-db macro (`dbt.type_numeric()`, `dbt.datediff()`, `dbt.concat()`).
Helper casting ada di `macros/clean.sql`. Kalau nanti butuh fungsi spesifik engine,
bikin macro dengan `adapter.dispatch` (`postgres__xxx` / `bigquery__xxx`).

## Struktur

```
airflow/            Dockerfile (Airflow 2.10.5 + dbt di venv terpisah)
dags/               logistics_medallion, bq_cost_monitor
include/generator/  data generator, deterministik per tanggal, sengaja ada data kotor
include/loader/     load CSV ke bronze, Postgres (COPY) atau BigQuery (load job)
include/finops/     guard dry-run, counter, bot Telegram, salinan ke Postgres
dbt/logistics_dwh/  profiles.yml (target local & bq), macros portable, models silver/gold
sql/init/           bikin db `dwh` + schema bronze/silver/gold di Postgres
bi/                 Superset: Dockerfile, config, bootstrap.py (bikin dashboard via API)
tests/              pytest untuk generator, loader, dan FinOps
docs/               rencana, arsitektur, ADR, baseline, panduan FinOps
streaming/          rencana Fase 5 (Spark + Kafka)
```

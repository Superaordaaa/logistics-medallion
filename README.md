# logistics-medallion

![ci](https://github.com/Superaordaaa/logistics-medallion/actions/workflows/ci.yml/badge.svg)

Pipeline batch logistik (fake data truk/shipment) dengan arsitektur medallion.
**Satu codebase, dua target:** Postgres lokal (`local`, buat dev) dan BigQuery sandbox (`bq`, buat "prod").

```
generator (Python)  ->  landing CSV  ->  bronze (raw, TEXT, append-only)
                                         -> dbt -> silver (dedupe, cast, cleaning)
                                                -> gold   (dim_* + SCD2 customer, dim_date, fct_shipment,
                                                           mart_direct_margin_daily)
                                                -> Looker Studio / Superset
Airflow mengorkestrasi semuanya, schedule harian 06:00 WIB.
```

## Struktur

```
airflow/            Dockerfile (Airflow 2.10.5 + dbt di venv terpisah)
dags/               logistics_medallion.py
include/generator/  data generator, deterministik per tanggal, sengaja ada data kotor
include/loader/     load CSV ke bronze, Postgres (COPY) atau BigQuery (load job)
dbt/logistics_dwh/  profiles.yml (target local & bq), macros portable, models silver/gold
sql/init/           bikin db `dwh` + schema bronze/silver/gold di Postgres
bi/                 Superset: Dockerfile (+ driver Postgres), config, bootstrap.py (bikin dashboard via API)
streaming/          rencana phase 2 (Kafka)
```

## Phase 1a: jalan di Postgres lokal

```bash
cp .env.example .env            # DWH_TARGET=local
# Linux/WSL: ganti AIRFLOW_UID di .env dengan hasil `id -u`
docker compose up -d --build
```

- Airflow: http://localhost:8080 (admin/admin). Unpause `logistics_medallion`, nanti catchup jalan dari 1 Des.
- Postgres DWH dari host: `localhost:5433`, db `dwh`, user `dwh`/`dwh`.

Cek hasil:
```sql
select * from gold.mart_direct_margin_daily order by order_date desc limit 20;
```

### Dashboard Superset (opsional, nambah ±1 GB RAM)

Ganti `SUPERSET_SECRET_KEY` di `.env` dengan string acak, lalu:
```bash
docker compose --profile bi up -d --build superset   # http://localhost:8088 (admin/admin)
python bi/bootstrap.py                               # butuh `requests`; aman dijalankan ulang
```

`bi/bootstrap.py` bikin koneksi database, dataset `gold.mart_direct_margin_daily`, metric, 8 chart, dan dashboard
lewat REST API Superset, jadi dashboard-nya bisa dibikin ulang dari repo, bukan hasil klik manual.
Margin %, late rate, dan rata-rata transit didefinisikan sebagai metric `SUM(...)/SUM(...)`, bukan rata-rata dari
kolom rasio per baris (yang hasilnya salah begitu di-group per segment atau rute).

Dashboard biaya BigQuery dibuat terpisah dengan `python bi/bootstrap.py finops-bigquery` (lihat [docs/finops.md](docs/finops.md)).

![Dashboard Direct Margin di Superset](docs/img/superset_direct_margin.png)

Mart hanya menghitung shipment `DELIVERED`, jadi 1–2 hari terakhir di grafik harian selalu turun: sebagian shipment
masih `IN_TRANSIT`. Angkanya naik sendiri setelah batch berikutnya masuk.

Backfill bronze dari dalam container (Postgres-nya di jaringan compose):
```bash
docker compose exec airflow-scheduler python /opt/airflow/scripts/run_local_batch.py \
  --start 2026-09-01 --end 2026-11-30 --landing /opt/airflow/data/landing
```

Jalanin dbt manual dari dalam container:
```bash
docker compose exec airflow-scheduler bash -c \
  "cd /opt/airflow/dbt/logistics_dwh && /opt/dbt_venv/bin/dbt build --profiles-dir . --target local"
```

## Phase 1b: pindah ke BigQuery sandbox

1. Bikin project GCP, buka BigQuery, dan pastikan banner "Sandbox" muncul.
2. IAM, lalu Service Account, dengan role **BigQuery Data Editor**, **Job User**, dan **Resource Viewer** (yang terakhir untuk counter biaya, lihat [docs/finops.md](docs/finops.md)). Download key JSON ke `keys/gcp-sa.json` (folder ini **jangan di-commit**).
3. Di `.env`: `DWH_TARGET=bq`, isi `GCP_PROJECT_ID`, `BQ_LOCATION`.
4. `docker compose up -d` (biar env baru kebaca), terus clear/run ulang DAG.

Dataset `bronze` dibikin loader, `silver` & `gold` dibikin dbt.

### Catatan sandbox
- Table/partition otomatis **expire 60 hari**. Semua bisa di-rebuild dari generator + dbt, jadi aman.
- Bronze sengaja append-only (tanpa DELETE/MERGE). Dedupe dikerjakan silver pakai `row_number()`.
- `fct_shipment` incremental. Di BigQuery itu jadi MERGE (DML). Kalau sandbox nolak DML:
  `dbt build --target bq --vars '{fct_materialization: table}'`
- `maximum_bytes_billed` di profiles = 1 GB per query, buat jaga jatah 1 TB/bulan.
- Load job via `load_table_from_file` nggak butuh GCS dan nggak makan kuota query.

## Kenapa SQL-nya bisa jalan di dua engine
Model cuma pakai fungsi yang ada di keduanya (`row_number`, `initcap`, `nullif`, `coalesce`)
dan dbt cross-db macro (`dbt.type_numeric()`, `dbt.datediff()`, `dbt.concat()`).
Helper casting ada di `macros/clean.sql`. Kalau nanti butuh fungsi spesifik engine,
bikin macro dengan `adapter.dispatch` (`postgres__xxx` / `bigquery__xxx`).

## Data kotor yang sengaja dibuat
| Masalah | Ditangani di |
|---|---|
| Shipment D-3..D dikirim ulang dengan status terbaru | `stg_shipments`: ambil `status_updated_at` terakhir |
| ~1% baris duplikat persis | `row_number()` dedupe |
| `delivered`, ` DELIVERED ` | `upper(trim())` + test `accepted_values` |
| Kota `jakarta` / ` JAKARTA ` | `initcap(lower(trim()))` |
| `toll_cost` kosong | `fct_shipment`: fallback ke tarif tol standar rute |
| Customer ganti tier/kota/segment di tanggal tertentu | `dim_customer_history` (SCD2 dari riwayat bronze, ADR-0006); mart pakai tier saat order |

## Kualitas & testing
- `pytest` untuk generator, loader & hitungan biaya BigQuery
- CI (GitHub Actions): unit test → dbt build + test → source freshness → incremental run → **idempotency check** (re-run batch yang sama, fingerprint gold harus identik) → sqlfluff
- Backfill tanpa Airflow dari host: `DWH_PG_HOST=localhost DWH_PG_PORT=5433 python scripts/run_local_batch.py --start 2026-09-01 --end 2026-11-30`
- Angka baseline Fase 1 (waktu build, jumlah baris, contoh data kotor, SCD2): [docs/baseline.md](docs/baseline.md)
- Arsitektur: [docs/architecture/](docs/architecture/) · Keputusan: [docs/adr/](docs/adr/)

## Roadmap
Lihat **[docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md)**. Ringkasnya:
Postgres lokal → FinOps → migrasi ke BigQuery → optimasi → Spark (telemetri batch + Kafka Structured Streaming) → full GCP serverless (Terraform) → production-grade `v1.0`.
Budget: **Rp0** (lihat aturan budget di plan).

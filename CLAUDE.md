# CLAUDE.md

Konteks buat Claude Code. Baca ini dulu sebelum ngubah apa pun.

## Project
Portfolio data engineering: pipeline batch logistik (data fiktif dari generator) dengan arsitektur medallion.
Alur cerita **harus tetap dari lokal dulu**: Postgres lokal → BigQuery sandbox → Spark/Kafka → full GCP serverless → `v1.0`.
Repo ini dipamerin di GitHub + seri post LinkedIn, jadi kejelasan, dokumentasi, dan riwayat commit/PR penting.

- Rencana & checklist per fase: `docs/PROJECT_PLAN.md` (sumber kebenaran untuk "lagi di fase apa")
- Arsitektur & diagram: `docs/architecture/README.md`
- Keputusan arsitektur: `docs/adr/` (bikin ADR baru untuk keputusan besar)
- Re-run / backfill / rollback: `docs/runbook.md` (baca sebelum trigger DAG manual atau reset bronze)

## Aturan keras
1. **Budget Rp0.** Jangan tambah resource cloud berbayar / yang nyala 24 jam. Jangan sarankan upgrade billing.
   BigQuery: selalu hormati `maximum_bytes_billed`, hindari `SELECT *` di tabel besar.
2. **SQL dbt harus portable** Postgres ↔ BigQuery (ADR-0002). Jangan pakai `QUALIFY`, `::cast`, `ILIKE`,
   `STRUCT`, `DISTINCT ON`, dsb. Pakai cross-db macro dbt (`dbt.type_numeric()`, `dbt.datediff()`, `dbt.concat()`)
   dan helper di `macros/clean.sql`. Fitur khas engine → `adapter.dispatch` atau `config()` per target.
3. **Bronze append-only** (ADR-0001): tanpa DELETE/UPDATE/MERGE. Dedupe di silver.
4. **Data fiktif saja.** Jangan pernah pakai/meniru data, nama tabel, atau logika internal perusahaan mana pun.
5. **Spark hanya untuk telemetri besar & streaming** (ADR-0005). Shipment/master tetap dbt.
6. Logika di Python/dbt, bukan di orchestrator (Airflow / Workflows cuma memanggil).
7. Jangan commit `.env`, `keys/*.json`, `data/landing/`.

## Struktur
```
dags/                     Airflow DAG (logistics_medallion, bq_cost_monitor, telemetry_daily = Spark via DockerOperator, truck_stream_hourly = load stream tiap jam)
include/generator/        generator data, deterministik per tanggal, sengaja kotor, + perubahan customer (CUSTOMER_CHANGES)
include/loader/           load CSV → bronze (DWH_TARGET=local: Postgres COPY, bq: BigQuery load job); load_telemetry = Parquet Spark → raw_truck_daily
include/finops/           bq_guard (dry-run), usage (counter + laporan Telegram), cost (hitungan murni, dites di CI), telegram (bot), mirror (ke Postgres)
include/migration/        backfill bronze ke BigQuery, reconcile gold Postgres vs BigQuery
include/monitoring/       freshness (alert bronze telat), table_sla (SLA gold 06:30 dari run_results dbt build)
dbt/logistics_dwh/        dbt project, profiles.yml punya target local & bq
infra/                    Terraform Fase 6 (di-apply 29 Des di project Free Trial; apply/destroy tetap keputusan Audra)
job/                      image Fase 6 (Cloud Run Jobs): Dockerfile + requirements; entrypoint include/job/run.py
scripts/                  run_local_batch.py (generate+load tanpa Airflow, juga di-mount ke container), gold_fingerprint.sql
bi/                       Superset (profile compose `bi`): Dockerfile + psycopg2, config, bootstrap.py (dashboard via REST API)
monitoring/               profile compose `monitoring`: statsd-exporter → Prometheus → Grafana (dashboard di-provision); butuh AIRFLOW_STATSD_ON=true di .env
tests/                    pytest
sql/init/                 init db dwh + schema bronze/silver/gold
streaming/                rencana Fase 5 (Spark + Kafka)
.github/workflows/ci.yml  CI
```

## Perintah
```bash
# stack lokal
cp .env.example .env && docker compose up -d --build        # Airflow http://localhost:8080 (admin/admin)

# unit test
pip install -r requirements-dev.txt && pytest -q

# generate + load bronze tanpa Airflow (butuh Postgres dari compose di localhost:5433)
DWH_PG_HOST=localhost DWH_PG_PORT=5433 python scripts/run_local_batch.py --start 2026-12-01 --end 2026-12-03

# image job Fase 6 (dari root repo)
docker build -f job/Dockerfile -t logistics-medallion-job .
docker run --rm --network logistics-medallion_default -e DWH_PG_HOST=postgres logistics-medallion-job load --date 2026-12-21 --target local

# dbt
cd dbt/logistics_dwh && dbt build --profiles-dir . --target local
dbt source freshness --profiles-dir . --target local
```

## Definition of done (tiap perubahan)
- `pytest` hijau, `dbt build` hijau di target `local`
- Kalau nyentuh model gold: cek idempotency (fingerprint gold sama setelah re-run batch yang sama)
  dan hasil incremental = full rebuild
- Model/kolom baru punya test di `_silver.yml` / `_gold.yml`
- Update checklist di `docs/PROJECT_PLAN.md`; kalau ada keputusan arsitektur baru → ADR baru;
  kalau arsitektur berubah → update diagram di `docs/architecture/`
- Commit kecil & deskriptif; satu fase = satu (atau beberapa) PR + git tag sesuai plan

## Status saat ini (22 Des 2026)
- Fase 0 jalan: stack sehat, DAG catchup 1–13 Des sukses, repo public `Superaordaaa/logistics-medallion`, CI GitHub hijau. Tag `v0.0-setup`.
- Fase 1 selesai, PR #1 sudah di-merge ke `main` (14 Des): backfill Sep–Nov, SCD2 `dim_customer_history` (ADR-0006),
  `dim_date`, mart point-in-time, `dbt build` 46/46, idempotency & incremental = full rebuild lolos, baseline di
  `docs/baseline.md`, dashboard Superset `direct-margin` via `python bi/bootstrap.py` (angka dicek = SQL langsung).
  Tag `v0.1-postgres-local`.
- Fase 2 selesai, PR #2 di-merge 16 Des, tag `v0.2-finops`: guard, counter, proyeksi, DAG `bq_cost_monitor`,
  bot Telegram, dashboard `finops-bigquery`.
- Fase 3 selesai, tag `v0.3-bq-migration`: 7 tabel gold identik di Postgres & BigQuery (`docs/migration.md`).
  Mode paralel `DWH_TARGETS=local,bq` aktif di laptop sejak 17 Des.
- Fase 4 (branch `phase-4-bq-optimization`): partition diukur, mati secara default karena sandbox menghapus partisi > 60 hari
  (ADR-0007, `docs/bq-optimization.md`). Jangan nyalakan `bq_partition` selama tanpa billing.
- Reset DWH dev (mis. setelah generator berubah): drop & create schema bronze/silver/gold, backfill ulang, clear DAG run.
- sqlfluff **blocking** di CI sejak 22 Des (0 pelanggaran). Jangan `sqlfluff fix` semua aturan sekaligus: pernah
  menggandakan macro Jinja. Fix per aturan (`--rules LT01,...`), lalu cek SQL hasil compile/fingerprint.
- Fase 5 selesai, tag `v0.5-spark-streaming` (PR #6 Spark batch, PR #7 Kafka + Structured Streaming).
- Generator shipment mengikuti telemetri sejak 22 Des (branch `fix-generator-consistency`): shipment hanya di perjalanan
  berangkat truk itu, ±29/hari. Telemetri tidak berubah. Jangan acak lagi truk/rute shipment.
- Pola kerja sejak Fase 5b: Claude yang ngetik & menjalankan, jelaskan tiap langkah (apa, kenapa, cara cek),
  lalu kasih 1 pertanyaan pemahaman.
- dbt di laptop: setelah edit `.yml`, pakai `--no-partial-parse`. Partial parse pernah diam-diam melewatkan 15 test gold
  (57 vs 72 node).
- Gaya bahasa dokumen: Bahasa Indonesia santai-profesional; identifier & kode dalam bahasa Inggris.

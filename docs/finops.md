# FinOps BigQuery

Status: kode siap dan dites dengan client palsu. Belum pernah dijalankan ke BigQuery asli.

## Cara kerja
1. **Guard** (`finops.bq_guard`): dry-run (gratis), dibulatkan ke aturan tagihan (minimum 10 MB per tabel), lalu ditolak kalau melewati batas 1 GB.
   Query yang lolos tetap dijalankan dengan `maximum_bytes_billed`.
2. **Counter** (`refresh_usage`): `INFORMATION_SCHEMA.JOBS_BY_PROJECT` → `ops.bq_usage_daily`.
3. **Laporan** (`report_usage`): pemakaian bulan ini, proyeksi akhir bulan, simulasi USD, dan storage, dikirim ke Discord.
   Statusnya ⚠️ kalau proyeksi query atau storage melewati 70% jatah.

Hari dan bulan dihitung dalam Pacific Time, dengan asumsi bulan tagihan Google Cloud mengikutinya.

## Setup (sekali)
1. Buat project di Google Cloud Console dan buka BigQuery. Pastikan ada tulisan **Sandbox**. Jangan hubungkan billing.
2. Buat service account dengan role berikut:

   | Role | Untuk |
   |---|---|
   | BigQuery Data Editor | bikin dataset & tabel |
   | BigQuery Job User | menjalankan query & load job |
   | BigQuery Resource Viewer | `bigquery.jobs.listAll`, dibutuhkan `JOBS_BY_PROJECT` |
   | BigQuery Metadata Viewer | `TABLE_STORAGE` |

3. Download key JSON ke `keys/gcp-sa.json` (sudah di-ignore git).
4. Buat webhook di Discord: Server Settings → Integrations → Webhooks.
5. Isi `GCP_PROJECT_ID` dan `DISCORD_WEBHOOK_URL` di `.env`. `DWH_TARGET` tetap `local` sampai Fase 3.
6. `docker compose up -d`, lalu unpause DAG `bq_cost_monitor`.

## Pakai guard
```bash
docker compose exec airflow-scheduler python -m finops.bq_guard /opt/airflow/scripts/query.sql
docker compose exec airflow-scheduler python -m finops.bq_guard /opt/airflow/scripts/query.sql --run
```

## Sumber
- [Pricing](https://cloud.google.com/bigquery/pricing) · [Sandbox](https://cloud.google.com/bigquery/docs/sandbox)
- [JOBS](https://cloud.google.com/bigquery/docs/information-schema-jobs) · [TABLE_STORAGE](https://cloud.google.com/bigquery/docs/information-schema-table-storage)

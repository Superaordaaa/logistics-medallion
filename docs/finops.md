# FinOps BigQuery

Status: guard, counter, dan laporan sudah dites ke BigQuery sandbox asli (16 Des 2026).

## Cara kerja
1. **Guard** (`finops.bq_guard`): dry-run (gratis), dibulatkan ke aturan tagihan (minimum 10 MB per tabel), lalu ditolak kalau melewati batas 1 GB.
   Query yang lolos tetap dijalankan dengan `maximum_bytes_billed`.
2. **Counter** (`refresh_usage`): `INFORMATION_SCHEMA.JOBS_BY_PROJECT` → `ops.bq_usage_daily`.
3. **Laporan** (`report_usage`): pemakaian bulan ini, proyeksi akhir bulan, simulasi USD, dan storage, dikirim ke Telegram.
   Statusnya ⚠️ kalau proyeksi query atau storage melewati 70% jatah.

4. **Bot** (`finops.telegram`, profile compose `bot`): balas `/biaya` dengan laporan yang sama. Hanya melayani `TELEGRAM_USER_ID`
   di chat pribadi; pesan dari user lain diabaikan. Pakai long polling, jadi nggak ada port yang dibuka.
5. **Dashboard** (`mirror_usage`): angka harian disalin ke Postgres (`ops.bq_usage_daily`), lalu dibaca Superset.
   Buka dashboard jadi nggak memakan kuota, Superset nggak perlu key GCP, dan riwayat tetap ada walau tabel sandbox expire 60 hari.
   Buat dashboard-nya dengan `python bi/bootstrap.py finops-bigquery` setelah DAG `bq_cost_monitor` sukses sekali.

Hari dan bulan dihitung dalam Pacific Time, dengan asumsi bulan tagihan Google Cloud mengikutinya.

## Setup (sekali)
1. Buat project di Google Cloud Console dan buka BigQuery. Pastikan ada tulisan **Sandbox**. Jangan hubungkan billing.
2. Buat service account dengan role berikut:

   | Role | Untuk |
   |---|---|
   | BigQuery Data Editor | bikin dataset & tabel |
   | BigQuery Job User | menjalankan query & load job |
   | BigQuery Resource Viewer | `bigquery.jobs.listAll`, dibutuhkan `JOBS_BY_PROJECT` |

3. Download key JSON ke `keys/gcp-sa.json` (sudah di-ignore git).
4. Siapkan bot Telegram (bagian di bawah).
5. Isi `GCP_PROJECT_ID` di `.env`. `DWH_TARGET` tetap `local` sampai Fase 3.
6. `docker compose up -d`, lalu unpause DAG `bq_cost_monitor`.

## Setup bot Telegram
1. Chat [@BotFather](https://t.me/BotFather), kirim `/newbot`, lalu ikuti langkahnya. Isi token ke `TELEGRAM_BOT_TOKEN` di `.env`.
2. Di BotFather, jalankan `/setjoingroups` → Disable, supaya bot nggak bisa dimasukkan ke grup.
3. Kirim `/start` ke bot, lalu lihat ID kamu (jalankan sebelum service `cost-bot` nyala):
   `docker compose run --rm --no-deps cost-bot python -m finops.telegram whoami`
4. Isi ID itu ke `TELEGRAM_USER_ID` di `.env`, lalu tes:
   `docker compose run --rm --no-deps cost-bot python -m finops.telegram test`
5. Nyalakan: `docker compose --profile bot up -d cost-bot`.

Kalau token bocor: BotFather → `/revoke`.

## Pakai guard
```bash
docker compose exec airflow-scheduler python -m finops.bq_guard /opt/airflow/scripts/query.sql
docker compose exec airflow-scheduler python -m finops.bq_guard /opt/airflow/scripts/query.sql --run
```

## Sumber
- [Pricing](https://cloud.google.com/bigquery/pricing) · [Sandbox](https://cloud.google.com/bigquery/docs/sandbox)
- [JOBS](https://cloud.google.com/bigquery/docs/information-schema-jobs)

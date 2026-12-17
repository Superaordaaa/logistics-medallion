# Migrasi Postgres → BigQuery (Fase 3)

Pipeline yang sama sekarang bisa jalan di Postgres dan BigQuery sandbox, dan isi gold keduanya sudah dicocokkan baris per baris.
Keputusan dasarnya ada di [ADR-0002](adr/0002-dual-target-dbt.md): satu codebase dbt, dua target.

## Hasil rekonsiliasi (16 Des 2026)

Data: 106 batch, 1 Sep – 15 Des 2026. Semua kolom dibandingkan kecuali `_loaded_at`, karena waktu load memang beda.

| Tabel gold | Baris Postgres | Baris BigQuery | Perbedaan |
|---|---|---|---|
| `fct_shipment` | 21.590 | 21.590 | 0 |
| `mart_direct_margin_daily` | 9.530 | 9.530 | 0 |
| `dim_date` | 730 | 730 | 0 |
| `dim_customer_history` | 45 | 45 | 0 |
| `dim_customer` | 40 | 40 | 0 |
| `dim_truck` | 30 | 30 | 0 |
| `dim_route` | 8 | 8 | 0 |

Uji negatif: revenue satu shipment digeser 1 rupiah di memori, dan langsung dilaporkan lengkap dengan `shipment_id`-nya.

Rekonsiliasi membuktikan kedua engine menghasilkan data yang **sama**, bukan bahwa rumusnya benar. Kebenaran rumus dijaga dbt test.

## Yang berubah

| Bagian | Postgres | BigQuery |
|---|---|---|
| Load bronze | `COPY` | load job, gratis dan tanpa GCS |
| `fct_shipment` | incremental (delete+insert) | dibangun ulang penuh, karena sandbox menolak DML |
| Model silver & gold lainnya | SQL sama | SQL sama |

Efek sampingnya bagus: `fct_shipment` incremental di Postgres terbukti sama dengan full rebuild di BigQuery.

### Urutan dedupe yang tidak pasti
`_loaded_at` cuma presisi detik, dan backfill memuat beberapa batch dalam detik yang sama. Akibatnya 14.529 shipment punya
baris terbaru dari lebih dari satu batch dengan `status_updated_at` dan `_loaded_at` yang persis sama. Pemenang `row_number()` jadi
terserah engine. Kolom bisnisnya kebetulan identik, jadi angka tidak pernah salah, tapi hasilnya tidak dijamin.

Perbaikannya: `_batch_date desc` masuk ke urutan di `stg_shipments`, `stg_customers`, `stg_trucks`, dan `stg_routes`.
Fingerprint gold di Postgres sama persis sebelum dan sesudah perubahan.

## Cara jalan paralel

Di `.env`:

| `DWH_TARGETS` | Yang jalan |
|---|---|
| kosong | Postgres saja (default) |
| `local,bq` | dua target, lalu task `reconcile` |
| `bq` | BigQuery saja |

```bash
# 1. isi bronze BigQuery dengan batch yang belum ada (aman diulang)
docker compose exec airflow-scheduler python -m migration.backfill --end 2026-12-15

# 2. bangun silver & gold
docker compose exec airflow-scheduler bash -c \
  "cd /opt/airflow/dbt/logistics_dwh && /opt/dbt_venv/bin/dbt build --profiles-dir . --target bq --target-path target/bq"

# 3. cocokkan
docker compose exec airflow-scheduler python -m migration.reconcile

# 4. isi DWH_TARGETS=local,bq di .env, lalu
docker compose up -d
```

Backfill menggabungkan semua batch yang kurang jadi satu load job per tabel: 95 batch selesai dalam 41 detik.
Versi awal dengan satu job per batch butuh sekitar 30 detik per hari data.

Rollback: kosongkan `DWH_TARGETS`, lalu `docker compose up -d`. Postgres tidak pernah berhenti dipakai, dan dashboard masih membacanya.

## Waktu & biaya

| | Postgres | BigQuery |
|---|---|---|
| `dbt build` (12 model + 34 test) | 3–4 detik ([baseline](baseline.md)) | 35 detik |
| Bytes ditagih per `dbt build` | – | 536 MiB |

Di ukuran ini Postgres lokal lebih cepat. Data yang dibaca kecil, tapi BigQuery menagih minimal 10 MB per tabel per query,
jadi 34 test ikut menambah tagihan. Sekali `dbt build` per hari berarti sekitar 16 GiB per bulan, di bawah 2% dari jatah 1 TiB.

## Batasan

- **Tabel sandbox expire 60 hari.** Silver dan gold dibuat ulang tiap run. Bronze hanya ditambah, jadi yang sekarang
  expire 14 Feb 2027; sesudahnya isi ulang dengan `migration.backfill` selama folder landing masih ada.
- **Storage 10 GiB berlaku seumur hidup.** Total tabel sekarang 27 MiB.
- **Rekonsiliasi menarik semua baris ke memori.** Cukup untuk puluhan ribu baris (36 detik); untuk jutaan, ganti ke agregat per hari.
- **CI hanya menguji Postgres.** Key GCP sengaja tidak ditaruh di GitHub.
- **Mode paralel aktif sejak 17 Des 2026.** Run pertamanya lewat scheduler (dipicu manual, batch 16 Des) hijau 12/12, 0 perbedaan.

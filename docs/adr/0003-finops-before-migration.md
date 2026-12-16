# ADR-0003: FinOps dibangun sebelum migrasi

**Status:** Accepted · **Tanggal:** 2026-12-14

## Konteks
BigQuery menagih berdasarkan bytes yang diproses (minimum 10 MB per query & per tabel),
sandbox punya jatah 1 TiB query per bulan + 10 GiB storage **seumur hidup** (nggak balik walau data dihapus),
dan budget project ini Rp0.

## Keputusan
- Guard dry-run sebelum query ad-hoc; `maximum_bytes_billed` di profile dbt.
- Counter harian dari `INFORMATION_SCHEMA.JOBS_BY_PROJECT` (pakai `total_bytes_billed`)
  + storage dari metadata tabel (`num_bytes`, API gratis), proyeksi linear ke akhir bulan.
- Alert Telegram kalau proyeksi > 70% jatah gratis.
- Semua ini siap **sebelum** query pertama ke BigQuery.
- Dashboard membaca salinan di Postgres, bukan langsung BigQuery, supaya membukanya nggak memakan kuota.

## Konsekuensi
- ✅ Tiap query sejak hari pertama tercatat → angka before/after optimasi bisa dipercaya.
- ✅ Risiko kehabisan jatah terdeteksi lebih awal.
- ⚠️ Sandbox nggak mendukung DML, jadi `ops.bq_usage_daily` dibangun ulang dengan `CREATE OR REPLACE TABLE`
  dari riwayat 180 hari. Riwayat yang lebih tua hanya ada di salinan Postgres.
- ⚠️ `INFORMATION_SCHEMA.TABLE_STORAGE` nggak dipakai karena harus diaktifkan dulu oleh admin project.
- ⚠️ Angka storage menunjukkan storage yang terpakai sekarang, bukan akumulasi jatah seumur hidup.
  Anggap angkanya batas bawah.
- ⚠️ Query counter ikut ditagih (minimum 10 MB per query), tapi kecil dibanding 1 TiB.
- ⚠️ Proyeksi linear kurang akurat untuk pemakaian yang berat di awal bulan (misal backfill).

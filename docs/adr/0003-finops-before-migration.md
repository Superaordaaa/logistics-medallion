# ADR-0003: FinOps dibangun sebelum migrasi

**Status:** Accepted · **Tanggal:** 2026-12-14

## Konteks
BigQuery menagih berdasarkan bytes yang diproses (minimum 10 MB per query & per tabel),
sandbox punya jatah 1 TiB query + 10 GiB storage per bulan, dan budget project ini Rp0.

## Keputusan
- Guard dry-run sebelum query ad-hoc; `maximum_bytes_billed` di profile dbt.
- Counter harian dari `INFORMATION_SCHEMA.JOBS_BY_PROJECT` (pakai `total_bytes_billed`)
  + storage dari `INFORMATION_SCHEMA.TABLE_STORAGE`, proyeksi linear ke akhir bulan.
- Alert Discord kalau proyeksi > 70% jatah gratis.
- Semua ini siap **sebelum** query pertama ke BigQuery.

## Konsekuensi
- ✅ Tiap query sejak hari pertama tercatat → angka before/after optimasi bisa dipercaya.
- ✅ Risiko kehabisan jatah terdeteksi lebih awal.
- ⚠️ Proyeksi linear kurang akurat untuk pemakaian yang berat di awal bulan (misal backfill).

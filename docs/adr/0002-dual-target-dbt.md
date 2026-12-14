# ADR-0002: Satu codebase dbt untuk Postgres & BigQuery

**Status:** Accepted · **Tanggal:** 2026-12-14

## Konteks
Pipeline dikembangkan di Postgres lokal (gratis, cepat) lalu dimigrasi ke BigQuery.
Memelihara dua set SQL berarti dua kali kerja dan risiko hasil berbeda.

## Keputusan
- `profiles.yml` punya target `local` (dbt-postgres) dan `bq` (dbt-bigquery); dipilih via `DWH_TARGET`.
- Model hanya memakai fungsi yang ada di kedua engine + cross-db macro dbt
  (`dbt.type_numeric()`, `dbt.datediff()`, `dbt.concat()`), helper di `macros/clean.sql`.
- Fungsi spesifik engine (kalau perlu) lewat `adapter.dispatch`.

## Konsekuensi
- ✅ Migrasi = ganti target + loader, bukan rewrite SQL.
- ✅ Validasi migrasi jadi sederhana: hasil kedua target harus identik.
- ⚠️ Nggak bisa langsung pakai fitur khas BigQuery (`QUALIFY`, `STRUCT`) di model bersama.
  Fitur optimasi BigQuery (partition/cluster) ditaruh di `config()` per target.

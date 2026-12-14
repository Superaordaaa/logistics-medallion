# ADR-0006: SCD2 customer dibangun dari riwayat bronze, bukan dbt snapshot

**Status:** Accepted · **Tanggal:** 2026-12-14

## Konteks
Customer bisa ganti tier, segment, atau kota. Margin per tier harus memakai tier yang berlaku **saat order**,
bukan tier hari ini. Jadi butuh dimensi SCD Type 2.

Cara standar di dbt adalah `snapshot`, tapi di project ini ada masalah:
- Strategi `check` mencatat `dbt_valid_from` = waktu snapshot dijalankan, bukan tanggal data. Backfill 3 bulan
  yang di-load sekaligus akan terekam sebagai satu versi, riwayatnya hilang.
- Strategi `timestamp` butuh `updated_at` yang berubah hanya saat isi berubah. Source di sini mengirim master
  lengkap tiap hari dengan `updated_at` = tanggal batch, jadi tiap hari dianggap versi baru.
- Tabel snapshot tidak ikut dibangun ulang oleh `--full-refresh`. Itu bertentangan dengan prinsip
  "semua bisa dibangun ulang dari bronze" (penting juga karena tabel sandbox BigQuery expire 60 hari).
- Snapshot di BigQuery memakai `MERGE`.

Bronze sudah menyimpan master customer lengkap per `_batch_date` (append-only, ADR-0001), jadi riwayatnya sudah ada.

## Keputusan
- `silver.stg_customer_daily`: 1 baris per customer per batch, atribut sudah dibersihkan.
- `gold.dim_customer_history`: versi baru setiap `segment | tier | city` berbeda dari batch sebelumnya
  (`lag()` per customer). `valid_from` = tanggal batch perubahan, `valid_to` eksklusif = `valid_from` versi berikutnya.
  Versi pertama berlaku sejak `1900-01-01` karena tidak ada data sebelum batch pertama.
- `gold.dim_customer` tetap 1 baris per customer (versi terbaru) untuk kebutuhan "kondisi sekarang".
- `mart_direct_margin_daily` join ke `dim_customer_history` secara point-in-time pada `order_date`.
- Generator menanam beberapa perubahan atribut di tanggal tetap (`CUSTOMER_CHANGES`) supaya SCD2 punya isi
  dan bisa dites. Shipment memakai tier yang berlaku pada `order_date`.

## Konsekuensi
- ✅ Deterministik dan bisa dibangun ulang penuh dari bronze; backfill menghasilkan riwayat yang benar.
- ✅ SQL portable (`lag`, `lead`, `row_number`), tanpa DML, aman untuk sandbox BigQuery.
- ✅ Idempotency check di CI ikut mencakup tabel ini.
- ⚠️ Model membaca seluruh riwayat customer di bronze tiap run. Kecil untuk 40 customer; untuk ribuan customer
  perlu incremental atau dedupe di bronze lebih dulu.
- ⚠️ Perubahan yang terjadi lalu kembali dalam satu hari tidak terlihat (granularitas = 1 batch per hari).
- ⚠️ Bergantung pada source yang mengirim master lengkap tiap hari. Kalau source berubah jadi kirim delta saja,
  model ini harus ditinjau ulang.

# ADR-0001: Bronze append-only, semua kolom teks

**Status:** Accepted · **Tanggal:** 2026-12-14

## Konteks
Source mengirim ulang shipment D-3..D dengan status terbaru, kadang ada duplikat persis,
dan format nilai nggak selalu bersih. BigQuery sandbox membatasi DML, dan load bronze harus
aman di-retry oleh Airflow.

## Keputusan
- Bronze hanya `INSERT`/load append, tanpa `DELETE`/`UPDATE`/`MERGE`.
- Semua kolom bisnis disimpan sebagai `TEXT`/`STRING`, ditambah `_batch_date`, `_loaded_at`, `_source_file`.
- Dedupe & casting dikerjakan di silver (`row_number()` by key, urut `status_updated_at`, `_loaded_at`).

## Konsekuensi
- ✅ Load nggak pernah gagal karena tipe data; data mentah selalu bisa diaudit ulang.
- ✅ Retry/re-run aman; idempotency dibuktikan di CI (fingerprint gold identik).
- ⚠️ Bronze tumbuh terus. Di BigQuery sandbox tertolong expiry 60 hari; di produksi perlu retensi/partition.
- ⚠️ Silver menanggung biaya scan bronze penuh. Nanti bisa diganti incremental by `_batch_date`.

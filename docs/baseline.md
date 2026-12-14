# Baseline Fase 1 (Postgres lokal)

Diukur 14 Des 2026 di laptop (Windows 11 + Docker Desktop/WSL2, RAM 16 GB), target dbt `local`, Postgres 16.

Data: backfill 1 Sep – 30 Nov 2026 (`run_local_batch` logic) + catchup DAG 1–13 Des 2026 (13 run Airflow, semua sukses),
plus 1× re-run batch 13 Des untuk uji idempotency.

## Waktu

| Langkah | Waktu |
|---|---|
| Generate + load bronze 91 hari (Sep–Nov) | ±25 detik |
| `dbt build` incremental (9 model + 20 test) | 3.05 detik |
| `dbt build --full-refresh` | 3.27 detik |

Data shipment masih ribuan baris per hari, jadi Postgres + dbt lebih dari cukup (lihat ADR-0005).

## Jumlah baris per layer

| Layer | Tabel | Baris |
|---|---|---|
| bronze | raw_shipments | 84.026 |
| bronze | raw_customers | 4.200 |
| bronze | raw_trucks | 3.150 |
| bronze | raw_routes | 840 |
| silver | stg_shipments | 21.202 |
| silver | stg_customers / stg_trucks / stg_routes | 40 / 30 / 8 |
| gold | fct_shipment | 21.202 |
| gold | mart_direct_margin_daily | 9.443 |

Ukuran database `dwh`: 35 MB.
Bronze ±4× silver karena tiap shipment dikirim ulang di batch D..D+3 (status terbaru) + ±1% duplikat persis.

## Data kotor: bronze vs silver

Satu shipment di bronze (dikirim ulang 4×, status berubah, casing beda):

| shipment_id | status (raw) | status_updated_at | _batch_date |
|---|---|---|---|
| SHP202609010001 | `IN_TRANSIT` | 2026-09-01 14:15:00 | 2026-09-01 |
| SHP202609010001 | `DELIVERED` | 2026-09-02 03:51:32 | 2026-09-02 |
| SHP202609010001 | `DELIVERED` | 2026-09-02 03:51:32 | 2026-09-03 |
| SHP202609010001 | `delivered` | 2026-09-02 03:51:32 | 2026-09-04 |

Di silver tinggal satu baris: `DELIVERED`, `2026-09-02 03:51:32`.

Variasi di bronze (sebelum backfill Des):
- status: 9 variasi (`DELIVERED`, `delivered`, ` DELIVERED `, dst.) → silver 3 nilai valid
- kota asal rute: 12 variasi (`jakarta`, ` JAKARTA `, ...) → silver 4 kota
- `toll_cost` kosong: 1.444 baris → di gold diisi tarif tol standar rute
- duplikat persis: 678 baris ekstra

Status `CREATED` belum pernah muncul: semua pickup ≤ 20:45 di hari order, sebelum batas batch 23:00.

## Uji kebenaran (lokal, belum di CI)

Pakai `scripts/gold_fingerprint.sql` (md5 isi gold, tanpa kolom metadata load):

1. **Idempotency:** load ulang batch 2026-12-13 + `dbt build` → fingerprint gold identik.
2. **Incremental = full rebuild:** `dbt build --full-refresh` → fingerprint identik dengan hasil incremental.

Catatan: versi awal `gold_fingerprint.sql` belum punya `order by`, jadi urutan baris `union all` bisa acak dan `diff` gagal
walau isinya sama. Sudah ditambah `order by tbl`.

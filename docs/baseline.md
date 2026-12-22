# Baseline Fase 1 (Postgres lokal)

> **Catatan 22 Des 2026:** angka shipment di bawah berasal dari generator lama (truk & rute acak, ±200 shipment/hari).
> Sejak generator shipment mengikuti telemetri (lihat "Utang data" di `PROJECT_PLAN.md`), volumenya ±29 shipment/hari:
> bronze `raw_shipments` 12.927 baris → silver/gold 3.317 shipment (1 Sep–21 Des). Waktu proses di bawah tetap jadi
> patokan untuk volume lama.

Diukur 14 Des 2026 di laptop (Windows 11 + Docker Desktop/WSL2, RAM 16 GB), target dbt `local`, Postgres 16.

Data: backfill 1 Sep – 30 Nov 2026 (logika `run_local_batch`) + catchup DAG 1–13 Des 2026 (13 run Airflow, semua sukses),
plus 1× re-run batch 13 Des untuk uji idempotency. Angka di bawah dari build ulang setelah SCD2 & `dim_date` ditambahkan.

## Waktu

| Langkah | Waktu |
|---|---|
| Generate + load bronze 91 hari (Sep–Nov) | ±25 detik |
| `dbt build` incremental (12 model + 34 test) | 3.1–4.2 detik |
| `dbt build --full-refresh` | 3.5 detik |

Data shipment masih ribuan baris per hari, jadi Postgres + dbt lebih dari cukup (lihat ADR-0005).

## Jumlah baris per layer

| Layer | Tabel | Baris |
|---|---|---|
| bronze | raw_shipments | 84.026 |
| bronze | raw_customers | 4.200 |
| bronze | raw_trucks | 3.150 |
| bronze | raw_routes | 840 |
| silver | stg_shipments | 21.202 |
| silver | stg_customer_daily | 4.160 |
| silver | stg_customers / stg_trucks / stg_routes | 40 / 30 / 8 |
| gold | fct_shipment | 21.202 |
| gold | dim_customer_history | 45 (40 customer, 4 di antaranya berubah) |
| gold | dim_date | 730 (2026–2027) |
| gold | mart_direct_margin_daily | 9.356 |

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

Variasi di bronze (batch Sep–Nov):
- status: 9 variasi (`DELIVERED`, `delivered`, ` DELIVERED `, dst.) → silver 3 nilai valid
- kota asal rute: 12 variasi (`jakarta`, ` JAKARTA `, ...) → silver 4 kota
- `toll_cost` kosong: 1.426 baris → di gold diisi tarif tol standar rute
- duplikat persis: 672 baris ekstra

Status `CREATED` belum pernah muncul: semua pickup ≤ 20:45 di hari order, sebelum batas batch 23:00.

## SCD2 customer (ADR-0006)

| customer_id | segment | tier | city | valid_from | valid_to | is_current |
|---|---|---|---|---|---|---|
| C005 | Automotive | C | Bekasi | 1900-01-01 | 2026-10-15 | false |
| C005 | Automotive | B | Bekasi | 2026-10-15 | 2026-12-10 | false |
| C005 | Automotive | A | Bekasi | 2026-12-10 | | true |
| C012 | E-commerce | B | Semarang | 1900-01-01 | 2026-11-01 | false |
| C012 | E-commerce | B | Jakarta | 2026-11-01 | | true |
| C023 | Retail | B | Bekasi | 1900-01-01 | 2026-11-20 | false |
| C023 | E-commerce | B | Bekasi | 2026-11-20 | | true |
| C031 | E-commerce | B | Semarang | 1900-01-01 | 2026-12-05 | false |
| C031 | E-commerce | A | Semarang | 2026-12-05 | | true |

Efek join point-in-time di mart, C005 per bulan:

| Bulan | Tier saat order | Shipment | Tarif rata-rata / km |
|---|---|---|---|
| 2026-09 | C | 155 | 7.500 |
| 2026-10 | C | 65 | 7.500 |
| 2026-10 | B | 71 | 6.500 |
| 2026-11 | B | 130 | 6.500 |
| 2026-12 | B | 43 | 6.500 |
| 2026-12 | A | 12 | 5.500 |

Kalau mart join ke `dim_customer` (tier sekarang), semua shipment C005 akan tercatat sebagai tier A.

## Uji kebenaran

Pakai `scripts/gold_fingerprint.sql` (md5 isi 5 tabel gold, tanpa kolom metadata load):

1. **Idempotency:** load ulang batch 2026-12-13 + `dbt build` → fingerprint gold identik (lokal, dan jadi step CI).
2. **Incremental = full rebuild:** `dbt build --full-refresh` → fingerprint identik dengan hasil incremental (baru lokal).

Catatan: versi awal `gold_fingerprint.sql` belum punya `order by`, jadi urutan baris `union all` bisa acak dan `diff` gagal
walau isinya sama. Sudah ditambah `order by tbl`.

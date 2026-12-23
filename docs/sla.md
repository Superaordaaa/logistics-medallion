# SLA

Dokumen ini berisi dua jenis SLA yang beda, jangan tertukar:
- **SLA pengiriman** (bisnis): truk sampai tepat waktu atau tidak. Seed `route_sla`, `fct_shipment.is_late`,
  `mart_truck_live_status.sla_status`. Bagian pertama di bawah.
- **SLA data per tabel** (operasional): tabel sudah segar sebelum jam yang dijanjikan ke pemakainya.
  Bagian [SLA data per tabel](#sla-data-per-tabel).

Istilah: yang diukur di sini sebenarnya SLO (*service level objective*), target internal tanpa kontrak.
Di repo tetap dipakai kata SLA karena itu yang umum dipakai tim data.

## SLA waktu tempuh per rute

Dibuat 22 Des 2026, setelah generator shipment mengikuti telemetri (shipment `pickup_at` / `delivered_at` = jam
berangkat & sampai di GPS).

### Kenapa bukan `base_hours`

Aturan lama: telat = `transit_hours > 1,3 × base_hours`. Dengan data yang konsisten dengan GPS, hasilnya cuma
2 dari 3.176 shipment telat, karena `base_hours` di master rute tidak cocok dengan perjalanan nyata:

| Rute | base_hours | p50 GPS | p90 GPS | Catatan |
|---|---|---|---|---|
| R01 Jakarta–Surabaya | 14 | 15,51 | 16,28 | selalu lewat: istirahat 35–60 mnt tidak dihitung |
| R03 Jakarta–Semarang | 8 | 9,27 | 9,88 | idem |
| R04 Jakarta–Yogyakarta | 10 | 11,17 | 11,90 | idem |
| R02 Jakarta–Bandung | 4 | 2,75 | 3,07 | selalu jauh di bawah |
| R06 Jakarta–Merak | 3 | 2,20 | 2,47 | idem |

### Target = p90 historis

Seed `route_sla` = p90 waktu tempuh shipment DELIVERED 1 Sep–31 Okt, dibulatkan **ke atas** per 0,1 jam.
Cara umum di logistik: janji yang 90% perjalanan masa lalu bisa memenuhinya. Telat = `is_late` di `fct_shipment`
(sudah sampai dan waktu tempuh > `sla_hours`).

```sql
select route_id, ceil(10 * percentile_cont(0.9) within group (order by transit_hours)) / 10 as sla_hours
from gold.fct_shipment
where status = 'DELIVERED' and order_date between '2026-09-01' and '2026-10-31'
group by 1 order by 1;
```

Supaya angkanya tidak "pasti 10%" karena dihitung dari data yang sama, target dipakai untuk mengukur periode lain:

| Periode | DELIVERED | Telat | % |
|---|---|---|---|
| 1 Sep–31 Okt (kalibrasi) | 1.778 | 133 | 7,5 % |
| 1 Nov–21 Des (uji) | 1.398 | 106 | 7,6 % |

Di bawah 10% karena pembulatan ke atas. Kalau nanti persentase telat di periode baru naik jauh, itu sinyal
operasional (atau target perlu dikalibrasi ulang), dan tanggal kalibrasi tersimpan di seed.

### Live: `mart_truck_live_status.sla_status`

Untuk truk yang sedang membawa shipment (stream Fase 5b): batas = `pickup_at + sla_hours`, ETA = sekarang +
sisa km / 60 km/jam. Sisa km dihitung dari posisi (garis lurus ke kota tujuan, seed `city_coords`), bukan dari km
yang dijumlah per window, karena stream bisa mulai setelah truk berangkat. Status: `NO_LOAD`, `ARRIVED`, `LATE`,
`AT_RISK`, `ON_TRACK`. Status truk juga dapat `ARRIVED` (diam di kota ujung rute), jadi truk yang sudah sampai
tidak lagi tercatat sebagai `STOPPED_LONG`.

Dicek ke generator untuk stream 21 Des 05:00–07:00: T006/T013/T016 `ARRIVED` (sampai 05:28/05:30/05:41, sebelum
batas), T014 pulang kosong dan sudah di kota asal, T002/T015/T023/T030 `ON_TRACK` dan memang sampai sebelum batas.

## SLA data per tabel

Dasar angkanya dari run nyata: DAG `logistics_medallion` mulai 06:00 WIB, rata-rata 2,6 menit, terlama 3 menit 52 detik
(grid Airflow 22 Des). Retry 1 kali dengan jeda 2 menit masih masuk sebelum 06:30.

| Tabel | Siap paling telat | Dicek oleh | Kalau meleset |
|---|---|---|---|
| bronze `raw_customers`, `raw_trucks`, `raw_routes`, `raw_shipments` | load H+1 ±06:01 WIB | `dbt source freshness`: warn > 26 jam, error > 50 jam | Telegram (`freshness_alert`) |
| bronze `raw_truck_daily` (Spark, DAG `telemetry_daily` 05:00) | H+1 ±05:05 WIB | sama | Telegram |
| bronze `raw_truck_window_5m` (stream, dinyalakan manual) | — | freshness warn saja | tidak ada (`meta: {alert: false}`) |
| semua gold (`dim_*`, `fct_*`, `mart_*`, 9 tabel) | H+1 **06:30 WIB** | task `table_sla`: status + jam selesai tiap model di `run_results.json` | Telegram (`table_sla`) |
| `mart_truck_live_status`, bagian stream | ±80 menit setelah event, saat DAG `truck_stream_hourly` aktif | tidak dicek otomatis | — |

Cara `table_sla` menilai (`include/monitoring/table_sla.py`):
- Target ditulis sekali di `dbt_project.yml` (`+meta: data_sla: ready_by_wib: "06:30"` di folder gold), jadi tampil juga
  di dbt docs per model. Tabel lain bisa diberi jam sendiri lewat `meta` di `_gold.yml`.
- Hasil per tabel: `GAGAL` (status bukan success), `TELAT` (selesai setelah batas), `TIDAK_DIBANGUN`
  (tidak ada di hasil `dbt build` run ini, atau `run_results.json` milik perintah/run lain).
- Tidak ada query ke warehouse. BigQuery tetap 0 byte.
- Run untuk batch yang batasnya sudah lewat > 24 jam (rerun, backfill, catchup) dilewati, karena telatnya disengaja.
  Rerun di hari yang sama tetap dinilai dan akan tercatat `TELAT`.

Angka stream: Parquet ≤ ±20 menit (window 5 menit + watermark 10 menit + trigger 5 menit), lalu load tiap jam di menit
45 dan dbt ±1 menit, jadi mart live paling lama ±80 menit di belakang event.

**Kejadian nyata 23 Des:** laptop mati sejak pagi, jadi `telemetry_daily` (05:00), `logistics_medallion` (06:00), dan
`bq_cost_monitor` (07:00) menyusul barengan jam 09:00. `table_sla` benar melaporkan 9 tabel `TELAT` di dua target
(selesai 09:04/09:06, telat 154/156 menit). Tapi ada yang lolos: `dbt_build` selesai 09:05:07, sedangkan telemetri
batch 22 Des baru masuk bronze 09:08:27. `fct_truck_utilization` berhenti di 21 Des (5.610 baris) tanpa error, karena
freshness 26 jam masih melihat load kemarin dan `table_sla` hanya menilai tabel dibangun, bukan isinya lengkap.
Diperbaiki dengan rerun `dbt_build` (5.640 baris, sampai 22 Des, reconcile 0 beda), lalu dua pengaman:
- Sensor `wait_telemetry` (ExternalTaskSensor, mode reschedule, cek tiap 5 menit, batas 2 jam): `dbt_build` menunggu
  task `bronze_truck_daily_<target>` di `telemetry_daily` untuk batch yang sama. Kalau telemetri gagal atau tidak
  datang, sensor di-skip (`soft_fail`) dan build tetap jalan, supaya shipment tetap masuk.
- Test `assert_utilization_covers_latest_batch`: utilisasi harus sampai tanggal batch shipment terakhir. Kalau sensor
  sampai di-skip, test ini yang membuat build merah dan `table_sla` melaporkan `GAGAL`. Disimulasikan dengan kondisi
  pagi itu (utilisasi berhenti 21 Des, batch 22 Des): test menemukan 1 baris → merah.

Celah yang disadari: kalau scheduler mati, `table_sla` tidak jalan dan tidak ada alert hari itu. Yang menangkap adalah
alert freshness bronze besoknya (> 26 jam) dan panel heartbeat scheduler di Grafana (profile `monitoring`).
Monitor dari luar Airflow (misalnya Cloud Monitoring di Fase 6) belum dibuat.

Dicoba 22 Des lewat `airflow tasks test` tanpa token Telegram: batch 21 Des dengan build sore hari → 9 tabel `TELAT`
651 menit; batch 18 Des → dilewati (rerun lama).

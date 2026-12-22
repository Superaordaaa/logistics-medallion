# SLA waktu tempuh per rute

Dibuat 22 Des 2026, setelah generator shipment mengikuti telemetri (shipment `pickup_at` / `delivered_at` = jam
berangkat & sampai di GPS).

## Kenapa bukan `base_hours`

Aturan lama: telat = `transit_hours > 1,3 × base_hours`. Dengan data yang konsisten dengan GPS, hasilnya cuma
2 dari 3.176 shipment telat, karena `base_hours` di master rute tidak cocok dengan perjalanan nyata:

| Rute | base_hours | p50 GPS | p90 GPS | Catatan |
|---|---|---|---|---|
| R01 Jakarta–Surabaya | 14 | 15,51 | 16,28 | selalu lewat: istirahat 35–60 mnt tidak dihitung |
| R03 Jakarta–Semarang | 8 | 9,27 | 9,88 | idem |
| R04 Jakarta–Yogyakarta | 10 | 11,17 | 11,90 | idem |
| R02 Jakarta–Bandung | 4 | 2,75 | 3,07 | selalu jauh di bawah |
| R06 Jakarta–Merak | 3 | 2,20 | 2,47 | idem |

## Target = p90 historis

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

## Live: `mart_truck_live_status.sla_status`

Untuk truk yang sedang membawa shipment (stream Fase 5b): batas = `pickup_at + sla_hours`, ETA = sekarang +
sisa km / 60 km/jam. Sisa km dihitung dari posisi (garis lurus ke kota tujuan, seed `city_coords`), bukan dari km
yang dijumlah per window, karena stream bisa mulai setelah truk berangkat. Status: `NO_LOAD`, `ARRIVED`, `LATE`,
`AT_RISK`, `ON_TRACK`. Status truk juga dapat `ARRIVED` (diam di kota ujung rute), jadi truk yang sudah sampai
tidak lagi tercatat sebagai `STOPPED_LONG`.

Dicek ke generator untuk stream 21 Des 05:00–07:00: T006/T013/T016 `ARRIVED` (sampai 05:28/05:30/05:41, sebelum
batas), T014 pulang kosong dan sudah di kota asal, T002/T015/T023/T030 `ON_TRACK` dan memang sampai sebelum batas.

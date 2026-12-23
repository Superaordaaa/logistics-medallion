# Runbook: re-run, backfill, rollback

Pegangan kalau ada yang salah. Isinya diambil dari kejadian nyata di repo ini; tiap bagian menyebut kapan prosedurnya
terakhir dipakai. Perintah ditulis dari root repo, Airflow & Postgres jalan lewat `docker compose`.

## 0. Kenapa re-run aman
- **Generator deterministik per tanggal.** Batch yang sama selalu menghasilkan isi yang sama.
- **Bronze append-only** ([ADR-0001](adr/0001-bronze-append-only.md)). Re-run menambah baris dengan `_loaded_at` baru,
  silver memilih versi terakhir. Tidak ada DELETE/UPDATE di jalur normal.
- **Bukti selalu sama:** fingerprint gold (`scripts/gold_fingerprint.sql`) sebelum dan sesudah. CI mengecek dua kasus:
  re-run batch terbaru (idempotency) dan re-run batch lama setelah batch baru (incremental = full rebuild).

```bash
# fingerprint Postgres (bandingkan sebelum vs sesudah)
docker exec -i logistics-medallion-postgres-1 psql -U dwh -d dwh -tA < scripts/gold_fingerprint.sql | md5sum
# Postgres vs BigQuery, semua kolom gold kecuali waktu load
docker compose exec airflow-scheduler python -m migration.reconcile
```

## 1. Cek cepat: sehat atau tidak
```bash
docker compose exec airflow-scheduler airflow dags list-import-errors        # harus "No data found"
docker compose exec airflow-scheduler airflow dags list-runs -d logistics_medallion -o plain | head -5
docker compose exec airflow-scheduler airflow dags next-execution logistics_medallion
docker compose exec airflow-scheduler bash -c \
  "cd /opt/airflow/dbt/logistics_dwh && /opt/dbt_venv/bin/dbt source freshness --profiles-dir . --target local"
```

Alert otomatis: task `source_freshness` → `freshness_alert` di DAG `logistics_medallion` mengirim Telegram kalau ada
source bronze berstatus warn (> 26 jam) atau error (> 50 jam). `raw_truck_window_5m` diberi `meta: {alert: false}`
karena stream cuma jalan kalau dinyalakan manual.

Task `table_sla` (setelah `dbt_build`, per target) mengirim Telegram kalau ada tabel gold `GAGAL`, `TELAT` (selesai
setelah 06:30 WIB), atau `TIDAK_DIBANGUN`. Sensor `wait_telemetry` membuat `dbt_build` menunggu telemetri batch yang sama (maks 2 jam, lalu di-skip). Kalau
`clear` seluruh run untuk batch sebelum 17 Des (belum ada run `telemetry_daily`), sensor akan menunggu 2 jam percuma.
Untuk batch itu, atau kalau bronze sudah benar dan cuma dbt yang perlu diulang, clear dari `dbt_build` ke bawah saja:
`airflow tasks clear logistics_medallion -s <logical> -e <logical> -t 'dbt_build$' -d -y` (dipakai 23 Des).

Rerun di hari yang sama (mis. `clear` sore hari) memang akan dilaporkan
`TELAT`; rerun batch yang batasnya lewat > 24 jam dilewati. Detail: [sla.md](sla.md#sla-data-per-tabel).

**Tanggal batch vs logical date.** DAG `logistics_medallion` jalan 06:00 WIB dan memproses tanggal WIB awal interval:

| Logical date (UTC) di Airflow | Batch | Jalan pada |
|---|---|---|
| `2026-12-20T23:00:00+00:00` | 21 Des | 22 Des 06:00 WIB |
| `2026-12-21T23:00:00+00:00` | 22 Des | 23 Des 06:00 WIB |

## 2. Re-run satu batch
**Pakai `clear` pada run yang sudah ada, jangan trigger manual.**

```bash
# ulang batch 21 Des (logical date 20 Des 23:00 UTC)
docker compose exec airflow-scheduler airflow tasks clear logistics_medallion \
  -s 2026-12-20T23:00:00+00:00 -e 2026-12-20T23:00:00+00:00 -y
```

Jebakan yang pernah kena (22 Des): `airflow dags trigger -e 2026-12-21T23:00:00+00:00` ternyata memproses interval
yang **berakhir** di tanggal itu (batch 21, bukan 22), dan run manual itu menempati logical date
`2026-12-21T23:00`. Akibatnya run terjadwal untuk tanggal yang sama tidak akan dibuat. Perbaikannya: hapus run manual
itu supaya `next-execution` kembali normal.

```bash
docker compose exec airflow-scheduler python -c "
from airflow.models import DagRun; from airflow.utils.session import create_session
with create_session() as s:
    print(s.query(DagRun).filter(DagRun.dag_id=='logistics_medallion',
          DagRun.run_id=='manual__2026-12-21T23:00:00+00:00').delete())"
```

Tanpa Airflow (dipakai di CI dan saat debugging):
```bash
docker compose exec airflow-scheduler python /opt/airflow/scripts/run_local_batch.py \
  --start 2026-12-19 --landing /opt/airflow/data/landing
docker compose exec airflow-scheduler bash -c \
  "cd /opt/airflow/dbt/logistics_dwh && /opt/dbt_venv/bin/dbt build --profiles-dir . --target local"
```
Re-run batch lama setelah batch baru **tidak perlu** `--full-refresh`: dicoba 22 Des (rerun 19 Des setelah 21 Des),
hasil incremental sama dengan bangun ulang penuh, fingerprint tetap.

## 3. Backfill rentang tanggal
**Postgres:**
```bash
docker compose exec airflow-scheduler python /opt/airflow/scripts/run_local_batch.py \
  --start 2026-09-01 --end 2026-11-30 --landing /opt/airflow/data/landing
```

**BigQuery:** pakai `migration.backfill`, bukan loop per hari. Semua batch yang kurang digabung jadi satu load job per
tabel (95 batch dalam 41 detik). Load job gratis, tapi jatahnya 1.500 per tabel per hari.
```bash
docker compose exec airflow-scheduler python -m migration.backfill --end 2026-12-21   # aman diulang
docker compose exec airflow-scheduler bash -c \
  "cd /opt/airflow/dbt/logistics_dwh && /opt/dbt_venv/bin/dbt build --profiles-dir . --target bq"
docker compose exec airflow-scheduler python -m migration.reconcile
```

**Telemetri** (DAG `telemetry_daily`, catchup aktif): proses ulang 1 tanggal tidak menyentuh tanggal lain
(output Parquet per `dt`). Loader bronze menerima rentang: `python -m loader.load_telemetry 2026-12-01 2026-12-03 --target local`.

## 4. Rollback
### 4a. Model dbt salah (kode)
1. `git revert <commit>` lalu `dbt build --full-refresh` di target yang kena.
2. Cek fingerprint / rekonsiliasi.

Rem yang sudah ada sebelum sampai sini:
- **Contract gold** menolak kolom hilang/bertambah atau tipe berubah *sebelum* query jalan, dan tabel lama tetap utuh
  (dicoba 22 Des: `capacity_ton` jadi teks → `dim_truck` ditolak, isi tabel tidak berubah).
- **Lint blocking** di CI.
- Setelah edit `.yml`, jalankan dbt dengan `--no-partial-parse`: partial parse pernah diam-diam melewatkan 15 test gold.

### 4b. Logika generator berubah (data bronze lama sudah tidak berlaku)
Re-run biasa **tidak cukup**: silver memilih versi dengan `status_updated_at` terbaru, jadi baris lama bisa tetap menang.
Untuk DWH dev, reset tabel bronze yang terdampak lalu isi ulang (dipakai 2× pada 22 Des saat generator shipment diganti):

1. Postgres: `TRUNCATE bronze.raw_shipments`. BigQuery: hapus tabel `bronze.raw_shipments`.
2. Backfill ulang kedua target (bagian 3).
3. `dbt build --full-refresh` di kedua target.
4. Rekonsiliasi harus 0 beda; fingerprint harus sama setelah satu re-run batch dan setelah full-refresh lagi.

Ini pengecualian dari append-only dan hanya untuk dev. Di produksi, perbaikan logika = batch koreksi dengan versi baru,
bukan menghapus riwayat.

### 4c. Mode paralel BigQuery bermasalah
Kosongkan `DWH_TARGETS` di `.env`, lalu `docker compose up -d`. Postgres tidak pernah berhenti dipakai, dan dashboard
membacanya ([migration.md](migration.md)).

## 5. Streaming (Kafka → Spark)
- **Job mati di tengah batch:** jalankan lagi dengan checkpoint yang sama. Batch yang belum di-commit diulang dengan
  offset yang sama persis (diuji 22 Des: 0 window kurang/lebih). File Parquet dari batch gagal yang tidak tercatat di
  `_spark_metadata` diabaikan loader.
- **Jangan pernah 2 job di 1 checkpoint.** Spark menghentikan salah satunya dengan `CONCURRENT_STREAM_LOG_UPDATE`.
  Cek `docker ps` sebelum menyalakan job baru.
- **Mulai dari nol:** hapus folder checkpoint **dan** folder sink bersamaan, jangan salah satu: log `_spark_metadata`
  di sink harus cocok dengan offset di checkpoint.
- **Laptop sleep atau RAM penuh** membuat executor kehilangan driver (`NullPointerException` di heartbeater).
  Jangan jalankan stream bersamaan dengan DAG `telemetry_daily` (Spark batch ±3 GB).

- **Load ke bronze** jalan otomatis tiap jam (DAG `truck_stream_hourly`). File state di `data/streaming/_loader_state/`
  aman dihapus: loader akan bertanya ke bronze sekali, lalu menulis ulang state.

Detail: [streaming/README.md](../streaming/README.md).

## 6. Metrik Airflow (Grafana)

Kalau profile `monitoring` nyala: http://localhost:3000, dashboard **Airflow: logistics-medallion**.
- Heartbeat 0 → scheduler mati, cek `docker compose ps` dan log `airflow-scheduler`.
- Import error > 0 → `airflow dags list-import-errors`.
- Task gagal > 0 → buka DAG di Airflow, lalu ikuti bagian 2.
- Counter sukses/gagal di-reset tiap `statsd-exporter` restart. Riwayat lengkap tetap di Airflow, bukan di sini.
- Profile dimatikan tapi `AIRFLOW_STATSD_ON` masih true: Airflow cuma gagal kirim UDP, DAG tetap jalan.
  Tetap kembalikan ke false biar log bersih.

## 7. Biaya BigQuery
- Semua query dbt dibatasi `maximum_bytes_billed` 1 GB; query ad-hoc lewat guard dry-run (`include/finops/bq_guard.py`).
- Laporan pemakaian harian masuk Telegram 07:00 WIB (DAG `bq_cost_monitor`). Kalau angkanya melonjak, lihat
  [finops.md](finops.md) bagian "Dampak streaming": tiap siklus dbt kena minimum 10 MB per tabel.
- Jangan nyalakan partition (`bq_partition`) di sandbox: partisi lebih dari 60 hari dihapus tanpa error (ADR-0007).

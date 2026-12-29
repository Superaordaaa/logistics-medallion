# infra/ — Fase 6 di GCP (Terraform)

Pipeline harian serverless (ADR-0004): **Cloud Scheduler → Workflows → Cloud Run Job** (`generate` → `load` → `dbt`)
→ BigQuery. Image job dari `job/Dockerfile`, landing di bucket GCS (`job/landing.py`), auth lewat service account
bawaan job (tanpa file key).

| Resource | Kenapa | Biaya |
|---|---|---|
| Bucket `<project>-landing` | file landing antar langkah (container Cloud Run dibuang tiap selesai) | puluhan KB/hari, hapus otomatis 30 hari |
| Artifact Registry | image job ±231 MB terkompresi | jatah gratis 0,5 GB → cleanup simpan 2 versi |
| Cloud Run Job `pipeline` | 3 eksekusi/hari, beberapa menit | bayar per detik, masuk jatah gratis |
| Workflows + Scheduler | urutan langkah + jadwal 06:00 WIB | jatah gratis (5.000 step/bulan, 3 job scheduler) |
| Dataset bronze/silver/gold/ops | BigQuery | query dibatasi `maximum_bytes_billed` di dbt |
| Dataproc Serverless | Spark telemetri, 1 batch per run (12 vCPU, ±3 menit) | ±$0,02/batch dari kredit |
| Budget (default USD 1; Free Trial Indonesia: IDR 16.000) + email | alarm 25% / 50% / 100% dari pemakaian kotor (`EXCLUDE_ALL_CREDITS`: kredit trial tidak dipotong dulu, jadi alarm tetap bunyi) | gratis |

Status 29 Des 2026: **sudah di-apply di project Free Trial** (30 resource). Run manual batch 28 Des sukses dalam
5 menit 26 detik: bronze 4 tabel (123 shipment), silver 7, gold 7 (`fct_shipment` 122 baris,
`mart_direct_margin_daily` 67). Scheduler dinyalakan setelah run manual sukses. Di project demo jadwalnya `0 6,18 * * *` (override
`schedule` di `terraform.tfvars`; default repo tetap 06:00). Workflow selalu memproses batch kemarin WIB, jadi run
18:00 = rerun batch yang sama: bukti idempotency harian di cloud (bronze append-only, silver dedupe, gold sama).
Project BigQuery sandbox (tanpa billing account) **tidak cukup**: Cloud Run, Workflows, Cloud Scheduler, dan
Artifact Registry menolak di-enable sebelum project terhubung ke billing account (dicek 22 Des di Console).

Scheduler dibuat **pause** (`scheduler_paused = true`), supaya jadwal 06:00 tidak jalan sebelum image ada.
Nyalakan setelah run manual sukses: `gcloud scheduler jobs resume pipeline-daily --location=us-central1`
atau set `scheduler_paused = false` lalu `terraform apply`.

## Cek tanpa akun GCP
```bash
docker run --rm -v "$PWD/infra:/w" -w /w hashicorp/terraform:1.9 init -backend=false
docker run --rm -v "$PWD/infra:/w" -w /w hashicorp/terraform:1.9 validate
```

## Kalau nanti di-apply (urutan)
0. Project baru + billing: `gcloud projects create <id>`, `gcloud billing projects link <id> --billing-account=<akun>`,
   lalu `gcloud services enable cloudresourcemanager.googleapis.com serviceusage.googleapis.com`
   (tanpa ini `plan` gagal 403 saat membaca project untuk budget; data source dibaca sebelum API lain di-enable).
   ADC: `gcloud auth application-default login` + `set-quota-project <id>`.
1. `cp terraform.tfvars.example terraform.tfvars`, isi project, billing account, email. Mata uang budget harus sama
   dengan billing account (`gcloud billing accounts describe <akun> --format="value(currencyCode)"`); Free Trial
   Indonesia = IDR, kalau dibiarkan USD API budget menolak 400.
2. `terraform apply -target=google_artifact_registry_repository.job` (repo dulu, image belum ada).
3. Build & push image ke output `image`:
   `docker build -f job/Dockerfile -t <image> . && docker push <image>`
   Kalau Docker Desktop tidak menemukan `docker-credential-gcloud` (PATH belum ter-update setelah install SDK):
   `gcloud auth print-access-token | docker login -u oauth2accesstoken --password-stdin https://us-central1-docker.pkg.dev`
4. `terraform apply` (sisanya). Dataset yang sudah ada: `terraform import 'google_bigquery_dataset.layer["bronze"]' <project>/bronze`.
5. Uji: `gcloud workflows run pipeline-daily --location us-central1 --data='{"date":"2026-12-21"}'`.
6. Selesai demo: `terraform destroy`.

## Terbukti saat apply (29 Des 2026)
- Binding `roles/run.viewer` untuk SA workflow cukup untuk polling operasi Cloud Run Job (run manual sukses).
- Budget berhasil dibuat dengan identitas pemilik billing account (ADC + quota project).
- Jalankan workflow manual **selalu dengan `--data`** (mis. `--data='{}'`): tanpa argumen, `args` bernilai null.

## Spark telemetri di Dataproc Serverless
Urutan workflow: `generate` → `load` → `telemetry-generate` → batch Spark → `telemetry-load` → `dbt`. Tidak ada
cluster yang menyala; tiap run membuat satu batch yang hilang setelah selesai.

- Skrip `spark/telemetry_daily.py` + `telemetry_clean.py` sama dengan DAG laptop, diunggah Terraform ke
  `gs://<bucket>/code/spark/`. `--check` (kunci jawaban generator) gagal = batch FAILED = workflow gagal.
- Output tetap Parquet di `gs://<bucket>/telemetry_daily/dt=.../`, lalu `telemetry-load` di Cloud Run memuatnya ke
  `bronze.raw_truck_daily` (bukan spark-bigquery connector: bronze butuh kolom metadata ADR-0001).
- Jaringan sendiri: subnet `10.10.0.0/24` dengan Private Google Access + firewall internal (syarat Serverless).
  Service account `pipeline-spark` (dataproc.worker + akses bucket); tanpa ini batch memakai Compute default SA
  yang Editor seluruh project.
- Kuota Free Trial `CPUS_ALL_REGIONS` = 12 vCPU = ukuran minimum batch (driver 4 + 2 executor × 4). Properti
  di `workflow.yaml` mengunci 2 executor, dan hanya satu batch boleh jalan sekaligus.
- Workflows belum punya connector untuk Dataproc Batches (`googleapis.dataproc.v1.projects.locations.batches`
  ditolak saat deploy), jadi batch dibuat lewat REST API lalu statusnya di-poll tiap 30 detik (maks 30 menit).
- `batchId` = `telemetry-<tanggal>-<8 huruf execution id>`, karena jadwal 06:00 & 18:00 memproses tanggal yang sama.
- Batch 28 Des (29 Des): 2 menit 52 detik, `CEK LOLOS` 30/30, 1.256 DCU-detik + 79.500 GB-detik shuffle
  (±$0,02 dari kredit), `fct_truck_utilization` sama persis dengan Postgres laptop.
- Lihat log driver: `gcloud dataproc batches describe <batchId> --region us-central1` → `runtimeInfo.outputUri`.

## Demo stream: Pub/Sub → GCS → Spark Structured Streaming
Workflow `stream-demo` (manual, tanpa jadwal): `stream-produce` → `stream-pull` → batch Spark
`stream_truck_events.py --source files` → `stream-load` → `dbt --select stg_truck_window_5m+`. Detail rancangan
dan hasil di `streaming/README.md`.

```bash
gcloud workflows run stream-demo --location us-central1 --data='{"date":"2026-12-21","start":"05:00","end":"07:00"}'
```

- Jangan jalankan bersamaan dengan `pipeline-daily` (06:00 / 18:00 WIB): keduanya butuh batch Dataproc
  12 vCPU = seluruh kuota Free Trial, batch kedua ditolak.
- Subscription `truck-events-pull`: ack deadline 600 detik, retensi 7 hari, `expiration_policy.ttl = ""`
  (default Google menghapus subscription yang diam 31 hari).
- Run 29 Des: 11 menit 44 detik, batch Spark 1.540 DCU-detik + 97.500 GB-detik shuffle (±$0,03).

## Langkah dbt di cloud
Workflow memanggil `dbt build --selector daily_batch` (`dbt/logistics_dwh/selectors.yml`): semua model kecuali
turunan `raw_truck_window_5m`, karena bronze stream baru ada di cloud setelah item Pub/Sub. Setelah itu, selector
dihapus dan workflow kembali ke `dbt build` penuh.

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
| Budget USD 1 + email | alarm 25% / 50% / 100% | gratis |

Status 22 Des 2026: **ditulis & lolos `terraform validate`, belum pernah di-apply.** Apply butuh project dengan
billing (Free Trial). Daftar trial adalah keputusan pemilik akun; tidak ada langkah di repo ini yang melakukannya.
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
1. `cp terraform.tfvars.example terraform.tfvars`, isi project, billing account, email.
2. `terraform apply -target=google_artifact_registry_repository.job` (repo dulu, image belum ada).
3. Build & push image ke output `image`:
   `docker build -f job/Dockerfile -t <image> . && docker push <image>`
4. `terraform apply` (sisanya). Dataset yang sudah ada: `terraform import 'google_bigquery_dataset.layer["bronze"]' <project>/bronze`.
5. Uji: `gcloud workflows run pipeline-daily --location us-central1 --data='{"date":"2026-12-21"}'`.
6. Selesai demo: `terraform destroy`.

## Belum teruji sampai apply
- Binding `roles/run.viewer` untuk SA workflow (polling operasi Cloud Run Job): dugaan, bukan hasil uji.
- Budget butuh izin di billing account untuk identitas yang menjalankan Terraform (provider sudah diberi
  `billing_project` + `user_project_override`, kemungkinan tetap perlu dicek saat apply).
- Jalankan workflow manual **selalu dengan `--data`** (mis. `--data='{}'`): tanpa argumen, `args` bernilai null.

## Langkah dbt di cloud
Workflow memanggil `dbt build --selector daily_batch` (`dbt/logistics_dwh/selectors.yml`): semua model kecuali
turunan `raw_truck_daily` dan `raw_truck_window_5m`, karena bronze itu baru ada di cloud setelah item Dataproc
Serverless dan Pub/Sub. Setelah itu, selector dihapus dan workflow kembali ke `dbt build` penuh.

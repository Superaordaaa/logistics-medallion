# ADR-0004: Cloud Run + Scheduler, bukan Cloud Composer

**Status:** Proposed · **Tanggal:** 2026-12-14

## Konteks
Fase 6 memindahkan orkestrasi ke GCP dengan budget Rp0 (kredit Free Trial, tanpa upgrade).
Cloud Composer adalah Airflow managed yang familiar, tapi environment-nya menyala terus
sehingga cepat menghabiskan kredit. Pipeline hanya jalan sekali sehari, beberapa menit.

## Keputusan
- Generator, loader, dan dbt dibungkus jadi container → **Cloud Run Jobs**.
- Jadwal via **Cloud Scheduler**; urutan langkah via **Workflows** (generate → load → dbt build).
- Airflow DAG tetap ada untuk mode lokal. Composer hanya dicoba singkat untuk dokumentasi, lalu dihapus.
- Infra didefinisikan di **Terraform** (`infra/`), `terraform destroy` setelah demo.

## Konsekuensi
- ✅ Biaya mendekati nol: bayar per eksekusi, sebagian besar masuk free tier.
- ✅ Bahan perbandingan "Composer vs serverless" untuk tulisan.
- ⚠️ Kehilangan UI Airflow (retry, backfill, lineage task) di cloud. Retry/backfill harus diatur di Workflows.
- ⚠️ Dua cara orkestrasi (lokal & cloud) harus menjalankan langkah yang sama; logika tetap di Python/dbt, bukan di orchestrator.

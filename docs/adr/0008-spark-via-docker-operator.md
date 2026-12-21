# ADR-0008: Airflow memanggil Spark lewat DockerOperator

**Status:** Accepted · **Tanggal:** 2026-12-21

## Konteks
Job `spark/telemetry_daily.py` harus jalan tiap hari dari Airflow (Fase 5a). Spark butuh JVM. Image Airflow
(`apache/airflow:2.10.5`) tidak punya Java, dan laptop cuma punya ±7,7 GB untuk Docker, sudah terpakai
Airflow, Postgres, dan bot. Ada dua pilihan:

1. **DockerOperator**: Airflow menyalakan container `apache/spark` per task lewat daemon Docker host, lalu membuangnya.
2. **SparkSubmitOperator**: Java + Spark dipasang di image Airflow, `spark-submit` jalan di container scheduler.

## Keputusan
- Pakai **DockerOperator** (DAG `telemetry_daily`), image yang sama dengan service compose `spark`.
- Socket Docker cuma di-mount ke `airflow-scheduler`. Dengan LocalExecutor hanya scheduler yang menjalankan task,
  jadi webserver dan bot tidak ikut dapat akses Docker.
- Bind mount di-request ke daemon host, jadi path-nya path laptop: `HOST_PROJECT_DIR` di `.env`
  (Windows: garis miring biasa, `D:/...`; `\` dibaca sebagai escape oleh env file).
- `max_active_runs=1` + `mem_limit=4g`: paling banyak satu container Spark sekaligus.
- Kontrak dengan Airflow cuma perintah + exit code: `--check` gagal → exit 1 → task gagal.

## Konsekuensi
- ✅ Image Airflow tetap ramping. Versi Spark dikunci di satu tempat (tag image), tanpa bentrok dependency Airflow.
- ✅ Memori Spark lepas dari scheduler: kalau Spark kena OOM, scheduler tidak ikut mati.
- ✅ Pindah ke cloud gampang (Fase 6): ganti operator ke Dataproc Serverless batch, job PySpark-nya sama.
- ⚠️ Akses socket Docker = akses root ke daemon host. Wajar untuk laptop dev, **tidak** untuk produksi
  (di sana pakai Dataproc Serverless / KubernetesPodOperator).
- ⚠️ `network_mode="none"` tidak bisa: Spark gagal start kalau nama host tidak ter-resolve.
- ⚠️ Run dengan tanggal sebelum `start_date` DAG ditandai sukses tanpa menjalankan task apa pun.
  Tes manual pakai tanggal ≥ `start_date`.

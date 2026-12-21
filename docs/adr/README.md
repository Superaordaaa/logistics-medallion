# Architecture Decision Records

Catatan singkat keputusan arsitektur: konteks, keputusan, konsekuensi.
Status: `Accepted` / `Proposed` / `Superseded by ADR-xxxx`.

| ADR | Judul | Status |
|---|---|---|
| [0001](0001-bronze-append-only.md) | Bronze append-only, semua kolom teks | Accepted |
| [0002](0002-dual-target-dbt.md) | Satu codebase dbt untuk Postgres & BigQuery | Accepted |
| [0003](0003-finops-before-migration.md) | FinOps dibangun sebelum migrasi | Accepted |
| [0004](0004-cloud-run-over-composer.md) | Cloud Run + Scheduler, bukan Cloud Composer | Proposed |
| [0005](0005-spark-scope.md) | Spark hanya untuk telemetri besar & streaming | Proposed |
| [0006](0006-scd2-from-bronze-history.md) | SCD2 customer dari riwayat bronze, bukan dbt snapshot | Accepted |
| [0007](0007-no-partition-in-sandbox.md) | Partition BigQuery mati secara default selama di sandbox | Accepted |
| [0008](0008-spark-via-docker-operator.md) | Airflow memanggil Spark lewat DockerOperator | Accepted |

Template: salin file mana pun, ganti nomor & isi.

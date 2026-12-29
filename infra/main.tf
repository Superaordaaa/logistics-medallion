# Fase 6: pipeline harian serverless (ADR-0004). Semua resource bayar per pakai, tidak ada yang menyala 24 jam.
# Alur: Cloud Scheduler → Workflows → Cloud Run Job (generate → load → dbt) → BigQuery.

locals {
  services = [
    "run.googleapis.com",
    "workflows.googleapis.com",
    "cloudscheduler.googleapis.com",
    "artifactregistry.googleapis.com",
    "bigquery.googleapis.com",
    "storage.googleapis.com",
    "iam.googleapis.com",
    "billingbudgets.googleapis.com",
    "monitoring.googleapis.com",
    "compute.googleapis.com", # jaringan untuk Dataproc Serverless
    "dataproc.googleapis.com",
    "pubsub.googleapis.com", # stream truk (pengganti Kafka lokal)
  ]
  image = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.job.repository_id}/job:${var.image_tag}"
}

resource "google_project_service" "apis" {
  for_each           = toset(local.services)
  service            = each.value
  disable_on_destroy = false
}

# ---------- Penyimpanan ----------

resource "google_storage_bucket" "landing" {
  name                        = "${var.project_id}-landing"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true # terraform destroy ikut menghapus isi bucket

  # Hanya folder data yang dihapus otomatis. code/ (skrip Spark) dan staging Dataproc tidak boleh ikut hilang
  # di hari ke-30, kalau tidak run terjadwal mulai gagal.
  lifecycle_rule {
    condition {
      age            = 30
      matches_prefix = ["landing/", "telemetry/", "telemetry_daily/", "stream/raw/"]
    }
    action { type = "Delete" }
  }
  depends_on = [google_project_service.apis]
}

# Dataset juga dibuat otomatis oleh loader & dbt; dikelola di sini supaya destroy bersih.
# Kalau dataset sudah ada di project ini: terraform import 'google_bigquery_dataset.layer["bronze"]' <project>/bronze
resource "google_bigquery_dataset" "layer" {
  for_each                   = toset(["bronze", "silver", "gold", "ops"])
  dataset_id                 = each.value
  location                   = var.bq_location
  delete_contents_on_destroy = true
  depends_on                 = [google_project_service.apis]
}

resource "google_artifact_registry_repository" "job" {
  repository_id = "logistics-medallion"
  location      = var.region
  format        = "DOCKER"

  # Jatah gratis 0,5 GB; image job ±231 MB terkompresi → simpan 2 versi terakhir saja
  cleanup_policy_dry_run = false
  cleanup_policies {
    id     = "keep-latest-2"
    action = "KEEP"
    most_recent_versions { keep_count = 2 }
  }
  cleanup_policies {
    id     = "delete-older"
    action = "DELETE"
    condition { tag_state = "ANY" }
  }
  depends_on = [google_project_service.apis]
}

# ---------- Identitas (izin minimal per peran, tanpa file key) ----------

resource "google_service_account" "job" {
  account_id   = "pipeline-job"
  display_name = "Cloud Run Job: generate, load, dbt"
}

resource "google_service_account" "workflow" {
  account_id   = "pipeline-workflow"
  display_name = "Workflows: menjalankan Cloud Run Job"
}

resource "google_service_account" "scheduler" {
  account_id   = "pipeline-scheduler"
  display_name = "Cloud Scheduler: memulai Workflows"
}

resource "google_project_iam_member" "job_bq" {
  for_each = toset(["roles/bigquery.jobUser", "roles/bigquery.dataEditor"])
  project  = var.project_id
  role     = each.value
  member   = "serviceAccount:${google_service_account.job.email}"
}

resource "google_storage_bucket_iam_member" "job_landing" {
  bucket = google_storage_bucket.landing.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.job.email}"
}

# run.developer di level job (bukan project): perlu untuk run dengan override argumen
resource "google_cloud_run_v2_job_iam_member" "workflow_runs_job" {
  name     = google_cloud_run_v2_job.pipeline.name
  location = var.region
  role     = "roles/run.developer"
  member   = "serviceAccount:${google_service_account.workflow.email}"
}

# Connector Workflows menunggu job selesai dengan membaca status operasinya (level project, read-only).
# Belum teruji sampai apply: kalau ternyata tidak perlu, hapus binding ini.
resource "google_project_iam_member" "workflow_reads_run_operations" {
  project = var.project_id
  role    = "roles/run.viewer"
  member  = "serviceAccount:${google_service_account.workflow.email}"
}

# Workflows memakai identitas job saat menjalankannya
resource "google_service_account_iam_member" "workflow_acts_as_job" {
  service_account_id = google_service_account.job.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.workflow.email}"
}

resource "google_project_iam_member" "scheduler_invokes_workflow" {
  project = var.project_id
  role    = "roles/workflows.invoker"
  member  = "serviceAccount:${google_service_account.scheduler.email}"
}

# ---------- Komputasi & orkestrasi ----------

resource "google_cloud_run_v2_job" "pipeline" {
  name                = "pipeline"
  location            = var.region
  deletion_protection = false

  template {
    task_count = 1
    template {
      service_account = google_service_account.job.email
      timeout         = "900s"
      max_retries     = 1
      containers {
        image = local.image
        resources {
          limits = { cpu = "1", memory = "2Gi" }
        }
        env {
          name  = "LANDING_DIR"
          value = "gs://${google_storage_bucket.landing.name}/landing"
        }
        env {
          name  = "TELEMETRY_DIR"
          value = "gs://${google_storage_bucket.landing.name}/telemetry"
        }
        env {
          name  = "TELEMETRY_DAILY_DIR"
          value = "gs://${google_storage_bucket.landing.name}/telemetry_daily"
        }
        env {
          name  = "PUBSUB_TOPIC"
          value = google_pubsub_topic.truck_events.id
        }
        env {
          name  = "PUBSUB_SUBSCRIPTION"
          value = google_pubsub_subscription.truck_events.id
        }
        env {
          name  = "STREAM_RAW_DIR"
          value = "gs://${google_storage_bucket.landing.name}/stream/raw"
        }
        env {
          name  = "STREAM_SINK_DIR"
          value = "gs://${google_storage_bucket.landing.name}/stream/truck_window_5m"
        }
        env {
          name  = "DWH_TARGET"
          value = "bq"
        }
        env {
          name  = "DBT_BQ_METHOD"
          value = "oauth" # ADC = service account job di atas
        }
        env {
          name  = "GCP_PROJECT_ID"
          value = var.project_id
        }
        env {
          name  = "BQ_LOCATION"
          value = var.bq_location
        }
      }
    }
  }
  depends_on = [google_project_service.apis]
}

resource "google_workflows_workflow" "daily" {
  name            = "pipeline-daily"
  region          = var.region
  service_account = google_service_account.workflow.id
  source_contents = "${file("${path.module}/workflow.yaml")}\n${file("${path.module}/workflow_lib.yaml")}"
  user_env_vars = {
    JOB_NAME = google_cloud_run_v2_job.pipeline.id
    BUCKET   = google_storage_bucket.landing.name
    REGION   = var.region
    SPARK_SA = google_service_account.spark.email
    SUBNET   = google_compute_subnetwork.dataproc.id
  }
  depends_on = [google_project_service.apis]
}

resource "google_cloud_scheduler_job" "daily" {
  name      = "pipeline-daily"
  region    = var.region
  schedule  = var.schedule
  time_zone = "Asia/Jakarta"
  paused    = var.scheduler_paused

  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/${google_workflows_workflow.daily.id}/executions"
    body        = base64encode(jsonencode({ argument = "{}" }))
    oauth_token {
      service_account_email = google_service_account.scheduler.email
    }
  }
  depends_on = [google_project_service.apis]
}

# ---------- Rem biaya ----------

resource "google_monitoring_notification_channel" "email" {
  display_name = "Budget alert"
  type         = "email"
  labels       = { email_address = var.alert_email }
  depends_on   = [google_project_service.apis]
}

resource "google_billing_budget" "monthly" {
  billing_account = var.billing_account
  display_name    = "logistics-medallion bulanan"

  budget_filter {
    projects = ["projects/${data.google_project.this.number}"]
    # Hitung pemakaian kotor. Default-nya (INCLUDE_ALL_CREDITS) memotong kredit Free Trial dulu, jadi selama
    # kredit masih ada angkanya Rp0 dan alarm tidak pernah bunyi walaupun kredit terkuras.
    credit_types_treatment = "EXCLUDE_ALL_CREDITS"
  }
  amount {
    specified_amount {
      currency_code = var.budget_currency
      units         = tostring(var.budget_amount)
    }
  }
  dynamic "threshold_rules" {
    for_each = [0.25, 0.5, 1.0]
    content { threshold_percent = threshold_rules.value }
  }
  all_updates_rule {
    monitoring_notification_channels = [google_monitoring_notification_channel.email.id]
    disable_default_iam_recipients   = false
  }
  depends_on = [google_project_service.apis]
}

data "google_project" "this" {}

# ---------- Spark telemetri: Dataproc Serverless (ADR-0005: Spark hanya untuk telemetri) ----------
# Tidak ada cluster yang menyala: Workflows membuat satu batch per run, batch hilang setelah selesai.
# Kuota Free Trial CPUS_ALL_REGIONS = 12 = ukuran minimum batch (driver 4 + 2 executor x 4 vCPU),
# jadi properti di workflow.yaml mengunci 2 executor dan hanya satu batch boleh jalan sekaligus.

resource "google_compute_network" "dataproc" {
  name                    = "dataproc"
  auto_create_subnetworks = false
  depends_on              = [google_project_service.apis]
}

resource "google_compute_subnetwork" "dataproc" {
  name                     = "dataproc-${var.region}"
  region                   = var.region
  network                  = google_compute_network.dataproc.id
  ip_cidr_range            = "10.10.0.0/24"
  private_ip_google_access = true # worker tanpa IP publik tetap bisa ke GCS
}

# Dataproc Serverless mewajibkan node di subnet bisa saling bicara (driver <-> executor)
resource "google_compute_firewall" "dataproc_internal" {
  name          = "dataproc-internal"
  network       = google_compute_network.dataproc.id
  direction     = "INGRESS"
  source_ranges = [google_compute_subnetwork.dataproc.ip_cidr_range]
  allow { protocol = "all" }
}

resource "google_service_account" "spark" {
  account_id   = "pipeline-spark"
  display_name = "Spark telemetri di Dataproc Serverless"
  depends_on   = [google_project_service.apis]
}

# Tanpa SA eksplisit, batch memakai Compute default SA (Editor seluruh project)
resource "google_project_iam_member" "spark_worker" {
  project = var.project_id
  role    = "roles/dataproc.worker"
  member  = "serviceAccount:${google_service_account.spark.email}"
}

resource "google_storage_bucket_iam_member" "spark_bucket" {
  bucket = google_storage_bucket.landing.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.spark.email}"
}

resource "google_project_iam_member" "workflow_creates_batches" {
  project = var.project_id
  role    = "roles/dataproc.editor"
  member  = "serviceAccount:${google_service_account.workflow.email}"
}

resource "google_service_account_iam_member" "workflow_acts_as_spark" {
  service_account_id = google_service_account.spark.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.workflow.email}"
}

# Skrip Spark yang sama dengan yang dipakai DAG telemetry_daily di laptop
resource "google_storage_bucket_object" "spark" {
  for_each = toset(["telemetry_daily.py", "telemetry_clean.py", "stream_truck_events.py"])
  bucket   = google_storage_bucket.landing.name
  name     = "code/spark/${each.value}"
  source   = "${path.module}/../spark/${each.value}"
  # tanpa ini, isi skrip yang berubah tidak terdeteksi sebagai perubahan
  source_md5hash = filemd5("${path.module}/../spark/${each.value}")
}

# ---------- Stream truk: Pub/Sub → GCS → Spark Structured Streaming (Dataproc Serverless) ----------
# Spark tidak punya source untuk Pub/Sub standar, jadi langkah stream-pull menulis pesan ke GCS sebagai NDJSON
# (include/streaming/pubsub.py). Workflow stream-demo dijalankan manual; tidak ada yang menyala terus.

resource "google_pubsub_topic" "truck_events" {
  name                       = "truck-events"
  message_retention_duration = "604800s" # 7 hari, sama dengan retensi topic Kafka lokal
  depends_on                 = [google_project_service.apis]
}

resource "google_pubsub_subscription" "truck_events" {
  name                       = "truck-events-pull"
  topic                      = google_pubsub_topic.truck_events.id
  ack_deadline_seconds       = 600 # pull semua pesan dulu, ack setelah file terunggah
  message_retention_duration = "604800s"
  expiration_policy {
    ttl = "" # default: subscription yang diam 31 hari dihapus Google
  }
}

resource "google_pubsub_topic_iam_member" "job_publishes" {
  topic  = google_pubsub_topic.truck_events.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${google_service_account.job.email}"
}

resource "google_pubsub_subscription_iam_member" "job_subscribes" {
  subscription = google_pubsub_subscription.truck_events.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_service_account.job.email}"
}

resource "google_workflows_workflow" "stream_demo" {
  name            = "stream-demo"
  region          = var.region
  service_account = google_service_account.workflow.id
  source_contents = "${file("${path.module}/workflow_stream.yaml")}\n${file("${path.module}/workflow_lib.yaml")}"
  user_env_vars = {
    JOB_NAME = google_cloud_run_v2_job.pipeline.id
    BUCKET   = google_storage_bucket.landing.name
    REGION   = var.region
    SPARK_SA = google_service_account.spark.email
    SUBNET   = google_compute_subnetwork.dataproc.id
  }
  depends_on = [google_project_service.apis]
}

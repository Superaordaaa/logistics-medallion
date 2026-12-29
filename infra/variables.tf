variable "project_id" {
  description = "Project GCP (Free Trial)."
  type        = string
}

variable "billing_account" {
  description = "ID billing account Free Trial (XXXXXX-XXXXXX-XXXXXX), untuk budget alert."
  type        = string
}

variable "region" {
  description = "us-central1: satu lokasi dengan dataset BigQuery US dan masuk jatah always-free GCS/Cloud Run."
  type        = string
  default     = "us-central1"
}

variable "bq_location" {
  type    = string
  default = "US"
}

variable "image_tag" {
  description = "Tag image job di Artifact Registry."
  type        = string
  default     = "latest"
}

variable "budget_amount" {
  description = "Budget bulanan dalam budget_currency. Kecil sekali: ini alarm, bukan izin belanja."
  type        = number
  default     = 1
}

variable "budget_currency" {
  description = "Harus sama dengan mata uang billing account (Free Trial Indonesia = IDR), kalau tidak API menolak 400."
  type        = string
  default     = "USD"
}

variable "alert_email" {
  description = "Email penerima budget alert (lewat notification channel Cloud Monitoring)."
  type        = string
}

variable "schedule" {
  description = "Cron Cloud Scheduler, zona Asia/Jakarta (sama dengan DAG lokal)."
  type        = string
  default     = "0 6 * * *"
}

variable "scheduler_paused" {
  description = "Scheduler dibuat dalam keadaan pause. Set false setelah image di-push dan run manual sukses."
  type        = bool
  default     = true
}

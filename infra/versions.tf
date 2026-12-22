terraform {
  required_version = ">= 1.6"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
  # State lokal (infra/terraform.tfstate, di-.gitignore). Satu orang, satu demo, lalu destroy.
}

provider "google" {
  project = var.project_id
  region  = var.region
  # Budgets API menolak panggilan dari kredensial user tanpa quota project
  billing_project       = var.project_id
  user_project_override = true
}

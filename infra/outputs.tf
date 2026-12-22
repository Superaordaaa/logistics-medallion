output "image" {
  description = "Tujuan docker push."
  value       = local.image
}

output "landing_bucket" {
  value = google_storage_bucket.landing.url
}

output "workflow" {
  value = google_workflows_workflow.daily.name
}

output "artifact_registry_repo" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.containers.repository_id}"
}

output "bucket_names" {
  value = { for k, b in google_storage_bucket.data_buckets : k => b.name }
}

output "policy_tag_id" {
  value = google_data_catalog_policy_tag.restricted_pii.id
}

output "service_account_emails" {
  value = { for k, sa in google_service_account.sa : k => sa.email }
}

output "notification_channel_id" {
  value = google_monitoring_notification_channel.email.id
}

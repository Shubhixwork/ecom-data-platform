resource "google_artifact_registry_repository" "containers" {
  location      = var.region
  repository_id = "ecom-platform"
  description   = "Container images for microservices and extractor"
  format        = "DOCKER"
  depends_on    = [google_project_service.services]
}

locals {
  buckets = {
    landing    = "${var.project_id}-landing"
    raw        = "${var.project_id}-raw"
    processed  = "${var.project_id}-processed"
    quarantine = "${var.project_id}-quarantine"
    artifacts  = "${var.project_id}-artifacts"
  }
}

resource "google_storage_bucket" "data_buckets" {
  for_each                    = local.buckets
  name                        = each.value
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = true
  depends_on                  = [google_project_service.services]

  dynamic "lifecycle_rule" {
    for_each = each.key == "raw" ? [1] : []
    content {
      condition {
        age = var.raw_retention_days
      }
      action {
        type = "Delete"
      }
    }
  }
}

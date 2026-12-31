locals {
  image_repo = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.containers.repository_id}"
}

# Allow orders-api to persist live mutations across scale-to-zero
resource "google_storage_bucket_iam_member" "orders_api_artifacts" {
  bucket = google_storage_bucket.data_buckets["artifacts"].name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.sa["orders_api"].email}"
}

# Allow file-generator to read orders-api token for order_items alignment
resource "google_secret_manager_secret_iam_member" "fgen_reads_token" {
  secret_id = google_secret_manager_secret.orders_api_token.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.sa["file_generator"].email}"
}

resource "google_cloud_run_v2_service" "orders_api" {
  name     = "orders-api"
  location = var.region
  ingress  = "INGRESS_TRAFFIC_ALL"

  template {
    service_account = google_service_account.sa["orders_api"].email
    scaling {
      min_instance_count = 0
      max_instance_count = 2
    }
    containers {
      image = "${local.image_repo}/orders-api:latest"
      resources {
        limits = {
          cpu    = "1"
          memory = "1Gi"
        }
      }
      env {
        name  = "ARTIFACTS_BUCKET"
        value = google_storage_bucket.data_buckets["artifacts"].name
      }
      env {
        name  = "CHAOS_ENABLED"
        value = "true"
      }
      env {
        name = "API_TOKEN"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.orders_api_token.secret_id
            version = "latest"
          }
        }
      }
      startup_probe {
        http_get {
          path = "/health"
        }
      }
    }
  }

  depends_on = [
    google_secret_manager_secret_iam_member.api_reads_token,
    google_storage_bucket_iam_member.orders_api_artifacts,
  ]
}

# Public Cloud Run endpoint; FastAPI enforces Bearer token (returns 401 on invalid tokens)
resource "google_cloud_run_v2_service_iam_member" "orders_api_invoker" {
  location = google_cloud_run_v2_service.orders_api.location
  name     = google_cloud_run_v2_service.orders_api.name
  role     = "roles/run.invoker"
  member   = "allUsers"
}

resource "google_cloud_run_v2_job" "file_generator" {
  name     = "file-generator"
  location = var.region

  template {
    template {
      service_account = google_service_account.sa["file_generator"].email
      max_retries     = 1
      timeout         = "600s"
      containers {
        image = "${local.image_repo}/file-generator:latest"
        resources {
          limits = {
            cpu    = "1"
            memory = "1Gi"
          }
        }
        env {
          name  = "LANDING_BUCKET"
          value = google_storage_bucket.data_buckets["landing"].name
        }
        env {
          name  = "ORDERS_API_URL"
          value = google_cloud_run_v2_service.orders_api.uri
        }
        env {
          name = "API_TOKEN"
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.orders_api_token.secret_id
              version = "latest"
            }
          }
        }
      }
    }
  }

  depends_on = [google_secret_manager_secret_iam_member.fgen_reads_token]
}

# Daily 02:00 UTC Cloud Scheduler trigger for file-generator
resource "google_cloud_scheduler_job" "file_generator_daily" {
  name      = "file-generator-daily"
  region    = var.region
  schedule  = "0 2 * * *"
  time_zone = "UTC"

  http_target {
    http_method = "POST"
    uri         = "https://run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${var.project_id}/jobs/${google_cloud_run_v2_job.file_generator.name}:run"
    oauth_token {
      service_account_email = google_service_account.sa["airflow"].email
    }
  }
}

output "orders_api_url" {
  value = google_cloud_run_v2_service.orders_api.uri
}

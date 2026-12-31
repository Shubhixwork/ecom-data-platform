resource "google_cloud_run_v2_job" "orders_extractor" {
  name     = "orders-extractor"
  location = var.region

  template {
    template {
      service_account = google_service_account.sa["extractor"].email
      max_retries     = 0
      timeout         = "900s"
      containers {
        image = "${local.image_repo}/orders-extractor:latest"
        resources {
          limits = {
            cpu    = "1"
            memory = "512Mi"
          }
        }
        env {
          name  = "RAW_BUCKET"
          value = google_storage_bucket.data_buckets["raw"].name
        }
        env {
          name  = "ORDERS_API_URL"
          value = google_cloud_run_v2_service.orders_api.uri
        }
        env {
          name  = "MAX_RPS"
          value = "4.0"
        }
        env {
          name  = "LOGICAL_DATE"
          value = "2026-12-01"
        }
        env {
          name  = "WINDOW_HOURS"
          value = "24"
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

  depends_on = [
    google_secret_manager_secret_iam_member.extractor_reads_token,
    google_storage_bucket_iam_member.extractor_writes_raw,
  ]
}

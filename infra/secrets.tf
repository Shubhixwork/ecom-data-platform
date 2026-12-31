resource "google_secret_manager_secret" "orders_api_token" {
  secret_id  = "orders-api-token"
  depends_on = [google_project_service.services]

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret" "pii_tokenization_key" {
  secret_id  = "pii-tokenization-key"
  depends_on = [google_project_service.services]

  replication {
    auto {}
  }
}

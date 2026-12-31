locals {
  service_accounts = {
    orders_api     = "Simulated upstream Orders API"
    file_generator = "Simulated file drop generator"
    extractor      = "Orders API incremental extractor"
    spark          = "Dataproc PySpark enrichment job"
    airflow        = "Airflow orchestrator VM"
    status_api     = "Dataset status and freshness API"
    pii_lookup     = "Audited support PII lookup API"
  }
}

resource "google_service_account" "sa" {
  for_each     = local.service_accounts
  account_id   = "sa-${replace(each.key, "_", "-")}"
  display_name = each.value
}

# --- Secret Manager access (resource-level) ---
resource "google_secret_manager_secret_iam_member" "api_reads_token" {
  secret_id = google_secret_manager_secret.orders_api_token.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.sa["orders_api"].email}"
}

resource "google_secret_manager_secret_iam_member" "extractor_reads_token" {
  secret_id = google_secret_manager_secret.orders_api_token.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.sa["extractor"].email}"
}

resource "google_secret_manager_secret_iam_member" "spark_reads_hmac" {
  secret_id = google_secret_manager_secret.pii_tokenization_key.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.sa["spark"].email}"
}

# --- GCS Bucket access (resource-level) ---
resource "google_storage_bucket_iam_member" "fgen_writes_landing" {
  bucket = google_storage_bucket.data_buckets["landing"].name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.sa["file_generator"].email}"
}

resource "google_storage_bucket_iam_member" "extractor_writes_raw" {
  bucket = google_storage_bucket.data_buckets["raw"].name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.sa["extractor"].email}"
}

resource "google_storage_bucket_iam_member" "spark_reads_landing_raw" {
  for_each = toset(["landing", "raw"])
  bucket   = google_storage_bucket.data_buckets[each.key].name
  role     = "roles/storage.objectViewer"
  member   = "serviceAccount:${google_service_account.sa["spark"].email}"
}

resource "google_storage_bucket_iam_member" "spark_writes_outputs" {
  for_each = toset(["processed", "quarantine", "artifacts"])
  bucket   = google_storage_bucket.data_buckets[each.key].name
  role     = "roles/storage.objectAdmin"
  member   = "serviceAccount:${google_service_account.sa["spark"].email}"
}

resource "google_storage_bucket_iam_member" "airflow_gcs_ops" {
  for_each = toset(["landing", "raw", "processed", "quarantine", "artifacts"])
  bucket   = google_storage_bucket.data_buckets[each.key].name
  role     = "roles/storage.objectAdmin"
  member   = "serviceAccount:${google_service_account.sa["airflow"].email}"
}

# --- Dataproc & BigQuery permissions ---
resource "google_project_iam_member" "spark_dataproc_worker" {
  project = var.project_id
  role    = "roles/dataproc.worker"
  member  = "serviceAccount:${google_service_account.sa["spark"].email}"
}

resource "google_project_iam_member" "airflow_dataproc_editor" {
  project = var.project_id
  role    = "roles/dataproc.editor"
  member  = "serviceAccount:${google_service_account.sa["airflow"].email}"
}

resource "google_service_account_iam_member" "airflow_acts_as_spark" {
  service_account_id = google_service_account.sa["spark"].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.sa["airflow"].email}"
}

resource "google_project_iam_member" "airflow_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.sa["airflow"].email}"
}

resource "google_project_iam_member" "status_api_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.sa["status_api"].email}"
}

resource "google_project_iam_member" "pii_lookup_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.sa["pii_lookup"].email}"
}

resource "google_bigquery_dataset_iam_member" "airflow_bq_datasets" {
  for_each   = google_bigquery_dataset.datasets
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.sa["airflow"].email}"
}

resource "google_bigquery_dataset_iam_member" "spark_bq_write" {
  for_each   = toset(["staging", "pii_vault", "ops"])
  dataset_id = google_bigquery_dataset.datasets[each.key].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.sa["spark"].email}"
}

resource "google_bigquery_dataset_iam_member" "status_api_reads_ops_marts" {
  for_each   = toset(["ops", "marts"])
  dataset_id = google_bigquery_dataset.datasets[each.key].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.sa["status_api"].email}"
}

resource "google_bigquery_dataset_iam_member" "pii_lookup_reads_vault" {
  dataset_id = google_bigquery_dataset.datasets["pii_vault"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.sa["pii_lookup"].email}"
}

resource "google_bigquery_dataset_iam_member" "pii_lookup_writes_audit" {
  dataset_id = google_bigquery_dataset.datasets["ops"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.sa["pii_lookup"].email}"
}

# Airflow needs to trigger Cloud Run jobs (extractor / file-generator) in Phase 2+
resource "google_project_iam_member" "airflow_run_developer" {
  project = var.project_id
  role    = "roles/run.developer"
  member  = "serviceAccount:${google_service_account.sa["airflow"].email}"
}

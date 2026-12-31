locals {
  bq_datasets = {
    staging   = "Raw-to-curated Spark staging tables"
    curated   = "Cleaned, SCD Type 2 dimensions and reconciled facts"
    marts     = "Business-ready analytics views and tables (tokenized only)"
    pii_vault = "Restricted raw customer PII accessible only to pii-lookup"
    ops       = "Pipeline runs, DQ results, deletion evidence, PII lookup audits"
  }
}

resource "google_bigquery_dataset" "datasets" {
  for_each                   = local.bq_datasets
  dataset_id                 = each.key
  location                   = var.region
  description                = each.value
  delete_contents_on_destroy = true
  depends_on                 = [google_project_service.services]
}

resource "google_data_catalog_taxonomy" "pii_taxonomy" {
  region                 = var.region
  display_name           = "ecom_pii_governance"
  description            = "Column-level access control for customer PII"
  activated_policy_types = ["FINE_GRAINED_ACCESS_CONTROL"]
  depends_on             = [google_project_service.services]
}

resource "google_data_catalog_policy_tag" "restricted_pii" {
  taxonomy     = google_data_catalog_taxonomy.pii_taxonomy.id
  display_name = "restricted_pii"
  description  = "Direct customer contact PII (name, email, phone, address)"
}

resource "google_project_iam_audit_config" "bq_data_access_logs" {
  project = var.project_id
  service = "bigquery.googleapis.com"

  audit_log_config {
    log_type = "DATA_READ"
  }
  audit_log_config {
    log_type = "DATA_WRITE"
  }
}

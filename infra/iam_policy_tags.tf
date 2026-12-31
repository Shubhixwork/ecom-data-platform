resource "google_data_catalog_policy_tag_iam_member" "pii_lookup_reads_restricted_pii" {
  policy_tag = google_data_catalog_policy_tag.restricted_pii.name
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member     = "serviceAccount:${google_service_account.sa["pii_lookup"].email}"
}

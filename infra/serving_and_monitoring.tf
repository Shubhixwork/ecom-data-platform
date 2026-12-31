# --- Consumer Personas for Scenario 11 (Support vs Analyst) ---
resource "google_service_account" "support_persona" {
  account_id   = "sa-support-agent"
  display_name = "Customer Support Persona (PII Lookup allowed)"
}

resource "google_service_account" "analyst_persona" {
  account_id   = "sa-analyst"
  display_name = "BI Analyst Persona (Marts only, Vault & PII Lookup denied)"
}

resource "google_project_iam_member" "analyst_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.analyst_persona.email}"
}

resource "google_bigquery_dataset_iam_member" "analyst_reads_marts" {
  dataset_id = google_bigquery_dataset.datasets["marts"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.analyst_persona.email}"
}

# --- status-api (Cloud Run) ---
resource "google_cloud_run_v2_service" "status_api" {
  name     = "status-api"
  location = var.region
  ingress  = "INGRESS_TRAFFIC_ALL"

  template {
    service_account = google_service_account.sa["status_api"].email
    scaling {
      min_instance_count = 0
      max_instance_count = 2
    }
    containers {
      image = "${local.image_repo}/status-api:latest"
      resources {
        limits = { cpu = "1", memory = "512Mi" }
      }
      env {
        name  = "PROJECT_ID"
        value = var.project_id
      }
      startup_probe {
        http_get { path = "/health" }
      }
    }
  }
}

resource "google_cloud_run_v2_service_iam_member" "status_api_public" {
  location = google_cloud_run_v2_service.status_api.location
  name     = google_cloud_run_v2_service.status_api.name
  role     = "roles/run.invoker"
  member   = "allUsers"
}

# --- pii-lookup (Cloud Run, STRICTLY IAM-authenticated) ---
resource "google_cloud_run_v2_service" "pii_lookup" {
  name     = "pii-lookup"
  location = var.region
  ingress  = "INGRESS_TRAFFIC_ALL"

  template {
    service_account = google_service_account.sa["pii_lookup"].email
    scaling {
      min_instance_count = 0
      max_instance_count = 2
    }
    containers {
      image = "${local.image_repo}/pii-lookup:latest"
      resources {
        limits = { cpu = "1", memory = "512Mi" }
      }
      env {
        name  = "PROJECT_ID"
        value = var.project_id
      }
      startup_probe {
        http_get { path = "/health" }
      }
    }
  }
}

resource "google_cloud_run_v2_service_iam_member" "pii_lookup_support_only" {
  location = google_cloud_run_v2_service.pii_lookup.location
  name     = google_cloud_run_v2_service.pii_lookup.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.support_persona.email}"
}

# --- Log-based metrics for Dashboard ---
resource "google_logging_metric" "pipeline_success_events" {
  name   = "ecom/pipeline_success_events"
  filter = "textPayload:\"SPARK_PUBLISH_SUCCESS\" OR textPayload:\"Published\" OR textPayload:\"BigQuery pipeline complete\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
  depends_on = [google_project_service.services]
}

resource "google_logging_metric" "quarantine_events" {
  name   = "ecom/quarantine_events"
  filter = "textPayload:\"DQ_QUARANTINE_SUMMARY\" OR textPayload:\"QuarantineThresholdExceeded\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
  depends_on = [google_project_service.services]
}

# --- Cloud Monitoring Dashboard ---
resource "google_monitoring_dashboard" "platform_dashboard" {
  dashboard_json = jsonencode({
    displayName = "E-Commerce Data Platform Operations"
    mosaicLayout = {
      columns = 48
      tiles = [
        {
          xPos = 0, yPos = 0, width = 24, height = 16
          widget = {
            title = "Orders API Requests & Error/429 Rates"
            xyChart = {
              dataSets = [{
                plotType = "STACKED_BAR"
                targetAxis = "Y1"
                minAlignmentPeriod = "60s"
                timeSeriesQuery = {
                  timeSeriesFilter = {
                    filter = "metric.type=\"run.googleapis.com/request_count\" resource.type=\"cloud_run_revision\" resource.label.\"service_name\"=\"orders-api\""
                    aggregation = {
                      alignmentPeriod = "60s"
                      perSeriesAligner = "ALIGN_SUM"
                      crossSeriesReducer = "REDUCE_SUM"
                      groupByFields = ["metric.label.\"response_code\""]
                    }
                  }
                }
              }]
            }
          }
        },
        {
          xPos = 24, yPos = 0, width = 24, height = 16
          widget = {
            title = "Cloud Run Job Executions (Extractor & File Generator)"
            xyChart = {
              dataSets = [{
                plotType = "STACKED_BAR"
                targetAxis = "Y1"
                minAlignmentPeriod = "60s"
                timeSeriesQuery = {
                  timeSeriesFilter = {
                    filter = "metric.type=\"run.googleapis.com/job/completed_execution_count\" resource.type=\"cloud_run_job\""
                    aggregation = {
                      alignmentPeriod = "60s"
                      perSeriesAligner = "ALIGN_DELTA"
                      crossSeriesReducer = "REDUCE_SUM"
                      groupByFields = ["resource.label.\"job_name\"", "metric.label.\"result\""]
                    }
                  }
                }
              }]
            }
          }
        },
        {
          xPos = 0, yPos = 16, width = 24, height = 16
          widget = {
            title = "Pipeline Publish & Dataset Refresh Events"
            xyChart = {
              dataSets = [{
                plotType = "LINE"
                targetAxis = "Y1"
                minAlignmentPeriod = "60s"
                timeSeriesQuery = {
                  timeSeriesFilter = {
                    filter = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.pipeline_success_events.name}\""
                    aggregation = {
                      alignmentPeriod = "60s"
                      perSeriesAligner = "ALIGN_SUM"
                      crossSeriesReducer = "REDUCE_SUM"
                    }
                  }
                }
              }]
            }
          }
        },
        {
          xPos = 24, yPos = 16, width = 24, height = 16
          widget = {
            title = "Quarantined & DQ Summary Events"
            xyChart = {
              dataSets = [{
                plotType = "LINE"
                targetAxis = "Y1"
                minAlignmentPeriod = "60s"
                timeSeriesQuery = {
                  timeSeriesFilter = {
                    filter = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.quarantine_events.name}\""
                    aggregation = {
                      alignmentPeriod = "60s"
                      perSeriesAligner = "ALIGN_SUM"
                      crossSeriesReducer = "REDUCE_SUM"
                    }
                  }
                }
              }]
            }
          }
        }
      ]
    }
  })
}

# --- 3 Alert Policies ---
resource "google_monitoring_alert_policy" "alert_freshness_slo" {
  display_name = "Ecom - Freshness SLO Breach"
  combiner     = "OR"
  conditions {
    display_name = "Freshness SLO breach logged"
    condition_matched_log {
      filter = "textPayload:\"FRESHNESS_SLO_BREACH\" OR jsonPayload.alert=\"FRESHNESS_SLO_BREACH\""
    }
  }
  alert_strategy {
    notification_rate_limit { period = "300s" }
  }
  notification_channels = [google_monitoring_notification_channel.email.name]
  documentation {
    content = "Dataset freshness exceeded SLA cut-off. Check Airflow sensors, orders-extractor, and status-api."
  }
}

resource "google_monitoring_alert_policy" "alert_failed_run" {
  display_name = "Ecom - Failed Pipeline Run"
  combiner     = "OR"
  conditions {
    display_name = "Pipeline job or Airflow task failed"
    condition_matched_log {
      filter = "(resource.type=\"cloud_run_job\" OR resource.type=\"gce_instance\") AND severity>=ERROR"
    }
  }
  alert_strategy {
    notification_rate_limit { period = "300s" }
  }
  notification_channels = [google_monitoring_notification_channel.email.name]
  documentation {
    content = "A pipeline run failed. Check Cloud Run Jobs, Dataproc, or Airflow task logs with run_id."
  }
}

resource "google_monitoring_alert_policy" "alert_dq_or_quarantine" {
  display_name = "Ecom - DQ Failure, Quarantine Spike, or Schema Drift"
  combiner     = "OR"
  conditions {
    display_name = "DQ gate, quarantine threshold, or breaking drift triggered"
    condition_matched_log {
      filter = "textPayload:(\"QuarantineThresholdExceeded\" OR \"DQ Gate FAILED\" OR \"BREAKING_SCHEMA_DRIFT\")"
    }
  }
  alert_strategy {
    notification_rate_limit { period = "300s" }
  }
  notification_channels = [google_monitoring_notification_channel.email.name]
  documentation {
    content = "Data quality threshold exceeded or breaking schema drift detected. Inspect quarantine/ and contracts/."
  }
}

output "status_api_url" {
  value = google_cloud_run_v2_service.status_api.uri
}

output "pii_lookup_url" {
  value = google_cloud_run_v2_service.pii_lookup.uri
}

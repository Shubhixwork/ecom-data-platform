resource "google_compute_instance" "airflow_vm" {
  name         = "airflow-vm"
  machine_type = "e2-medium"
  zone         = "${var.region}-a"
  tags         = ["airflow-vm"]

  boot_disk {
    initialize_params {
      image = "debian-cloud/debian-12"
      size  = 30
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.subnet.id
    access_config {}
  }

  service_account {
    email  = google_service_account.sa["airflow"].email
    scopes = ["cloud-platform"]
  }

  metadata_startup_script = <<-SCRIPT
    #!/bin/bash
    set -e
    apt-get update -y
    apt-get install -y docker.io
    systemctl enable --now docker
    mkdir -p /opt/airflow/{dags,sql,logs,plugins}
    gcloud storage cp "gs://${var.project_id}-artifacts/dags/*" /opt/airflow/dags/ || true
    gcloud storage cp "gs://${var.project_id}-artifacts/sql/*" /opt/airflow/sql/ || true
    docker rm -f airflow || true
    docker run -d --name airflow --restart unless-stopped \
      -p 8080:8080 \
      -e AIRFLOW__CORE__EXECUTOR=LocalExecutor \
      -e AIRFLOW__CORE__LOAD_EXAMPLES=false \
      -e GCP_PROJECT_ID="${var.project_id}" \
      -e GCP_REGION="${var.region}" \
      -e POLICY_TAG_ID="${google_data_catalog_policy_tag.restricted_pii.id}" \
      -v /opt/airflow/dags:/opt/airflow/dags \
      -v /opt/airflow/sql:/opt/airflow/sql \
      -v /opt/airflow/logs:/opt/airflow/logs \
      apache/airflow:2.10.3-python3.11 standalone
  SCRIPT
}

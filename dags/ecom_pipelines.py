from datetime import datetime, timedelta, timezone
import json
import logging
import os
import subprocess

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocDeleteClusterOperator,
    DataprocSubmitJobOperator,
)
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.utils.trigger_rule import TriggerRule

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "forbes-advisor-de-l3")
REGION = os.environ.get("GCP_REGION", "us-central1")
ARTIFACTS_BUCKET = f"{PROJECT_ID}-artifacts"
LANDING_BUCKET = f"{PROJECT_ID}-landing"
RAW_BUCKET = f"{PROJECT_ID}-raw"
PROCESSED_BUCKET = f"{PROJECT_ID}-processed"
QUARANTINE_BUCKET = f"{PROJECT_ID}-quarantine"

ORDERS_READY = Dataset(f"gs://{RAW_BUCKET}/orders")
FILES_READY = Dataset(f"gs://{LANDING_BUCKET}/daily_files")
PRODUCTS_READY = Dataset(f"gs://{LANDING_BUCKET}/products")


def alert_on_failure(context):
    ti = context["task_instance"]
    logging.error(json.dumps({
        "alert": "AIRFLOW_TASK_FAILED",
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "logical_date": str(context.get("logical_date")),
        "error": str(context.get("exception")),
        "log_url": ti.log_url,
    }))


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": alert_on_failure,
}

with DAG(
    dag_id="01_orders_hourly_ingest",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule="15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
) as dag_orders:
    CloudRunExecuteJobOperator(
        task_id="run_orders_extractor",
        project_id=PROJECT_ID,
        region=REGION,
        job_name="orders-extractor",
        overrides={"container_overrides": [{"env": [
            {"name": "LOGICAL_DATE", "value": "{{ data_interval_start.strftime('%Y-%m-%dT%H:%M:%SZ') }}"},
            {"name": "WINDOW_HOURS", "value": "1"},
            {"name": "RUN_ID", "value": "{{ run_id }}"},
        ]}]},
        outlets=[ORDERS_READY],
    )

with DAG(
    dag_id="02_daily_files_ingest",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
) as dag_files:
    CloudRunExecuteJobOperator(
        task_id="run_file_generator",
        project_id=PROJECT_ID,
        region=REGION,
        job_name="file-generator",
        overrides={"container_overrides": [{"env": [
            {"name": "TARGET_DATE", "value": "{{ ds }}"},
            {"name": "FORCE_PRODUCTS", "value": "false"},
        ]}]},
        outlets=[FILES_READY],
    )

with DAG(
    dag_id="03_weekly_products_ingest",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule="0 1 * * 0",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
) as dag_products:
    CloudRunExecuteJobOperator(
        task_id="run_weekly_products",
        project_id=PROJECT_ID,
        region=REGION,
        job_name="file-generator",
        overrides={"container_overrides": [{"env": [
            {"name": "TARGET_DATE", "value": "{{ ds }}"},
            {"name": "FORCE_PRODUCTS", "value": "true"},
        ]}]},
        outlets=[PRODUCTS_READY],
    )


def evaluate_cutoff_policy(**context):
    from google.cloud import storage
    ds = context["ds"]
    items_ok = storage.Client().bucket(LANDING_BUCKET).blob(f"order_items/dt={ds}/_SUCCESS").exists()
    if not items_ok:
        logging.error(json.dumps({"alert": "FRESHNESS_SLO_BREACH", "target_date": ds, "status": "PROVISIONAL"}))
        return "PROVISIONAL"
    return "FINAL"


def run_bigquery_pipeline(**context):
    ds = context["ds"]
    status = context["ti"].xcom_pull(task_ids="check_0600_cutoff") or "FINAL"
    subprocess.run([
        "python3", "/opt/airflow/sql/load_and_run.py",
        "--project-id", PROJECT_ID,
        "--target-date", ds,
        "--run-id", context["run_id"],
        "--policy-tag-id", os.environ["POLICY_TAG_ID"],
        "--sql-dir", "/opt/airflow/sql",
        "--force-status", status,
    ], check=True)


with DAG(
    dag_id="04_downstream_spark_and_bq",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=[FILES_READY],
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
) as dag_downstream:
    wait_items = GCSObjectExistenceSensor(
        task_id="wait_for_order_items_success",
        bucket=LANDING_BUCKET,
        object="order_items/dt={{ ds }}/_SUCCESS",
        mode="reschedule",
        poke_interval=60,
        timeout=14400,
        soft_fail=True,
    )
    cutoff = PythonOperator(task_id="check_0600_cutoff", python_callable=evaluate_cutoff_policy)
    create_cluster = DataprocCreateClusterOperator(
        task_id="create_ephemeral_dataproc",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name="ecom-af-{{ ds_nodash }}",
        cluster_config={
            "master_config": {"num_instances": 1, "machine_type_uri": "e2-standard-4", "disk_config": {"boot_disk_size_gb": 50}},
            "gce_cluster_config": {
                "subnetwork_uri": "ecom-subnet",
                "internal_ip_only": True,
                "service_account": f"sa-spark@{PROJECT_ID}.iam.gserviceaccount.com",
            },
            "lifecycle_config": {"idle_delete_ttl": {"seconds": 600}},
        },
    )
    submit_spark = DataprocSubmitJobOperator(
        task_id="run_spark_enrichment",
        project_id=PROJECT_ID,
        region=REGION,
        job={
            "placement": {"cluster_name": "ecom-af-{{ ds_nodash }}"},
            "pyspark_job": {
                "main_python_file_uri": f"gs://{ARTIFACTS_BUCKET}/spark/transform.py",
                "python_file_uris": [f"gs://{ARTIFACTS_BUCKET}/spark/contracts_validator.py"],
                "file_uris": [
                    f"gs://{ARTIFACTS_BUCKET}/contracts/orders.yaml",
                    f"gs://{ARTIFACTS_BUCKET}/contracts/order_items.yaml",
                    f"gs://{ARTIFACTS_BUCKET}/contracts/customers.yaml",
                    f"gs://{ARTIFACTS_BUCKET}/contracts/products.yaml",
                    f"gs://{ARTIFACTS_BUCKET}/contracts/fx_rates.yaml",
                ],
                "args": [
                    "--project-id", PROJECT_ID, "--target-date", "{{ ds }}", "--lookback-days", "7",
                    "--run-id", "{{ run_id }}", "--landing-bucket", LANDING_BUCKET, "--raw-bucket", RAW_BUCKET,
                    "--processed-bucket", PROCESSED_BUCKET, "--quarantine-bucket", QUARANTINE_BUCKET, "--contracts-dir", ".",
                ],
            },
        },
    )
    delete_cluster = DataprocDeleteClusterOperator(
        task_id="delete_ephemeral_dataproc",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name="ecom-af-{{ ds_nodash }}",
        trigger_rule=TriggerRule.ALL_DONE,
    )
    run_bq = PythonOperator(task_id="load_bq_and_dq_gates", python_callable=run_bigquery_pipeline)

    wait_items >> cutoff >> create_cluster >> submit_spark >> delete_cluster >> run_bq

import argparse
import os
import subprocess
import sys
from datetime import datetime, timezone
from google.cloud import bigquery, storage


def run_bq_load(project_id: str, table: str, gcs_uri: str, hive_prefix: str = ""):
    cmd = [
        "bq", "load", "--source_format=PARQUET", "--replace=true",
        "--project_id", project_id,
    ]
    if hive_prefix:
        cmd.extend(["--hive_partitioning_mode=AUTO", f"--hive_partitioning_source_uri_prefix={hive_prefix}"])
    cmd.extend([table, gcs_uri])
    print(f"Running: {' '.join(cmd)}")
    subprocess.run(cmd, check=True)


def ensure_vault_table_with_policy_tag(client: bigquery.Client, project_id: str, policy_tag_id: str):
    table_ref = f"{project_id}.pii_vault.customer_pii"
    schema = [
        bigquery.SchemaField("customer_token", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("customer_id", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("name", "STRING", policy_tags=bigquery.PolicyTagList(names=[policy_tag_id])),
        bigquery.SchemaField("email", "STRING", policy_tags=bigquery.PolicyTagList(names=[policy_tag_id])),
        bigquery.SchemaField("phone", "STRING", policy_tags=bigquery.PolicyTagList(names=[policy_tag_id])),
        bigquery.SchemaField("address", "STRING", policy_tags=bigquery.PolicyTagList(names=[policy_tag_id])),
        bigquery.SchemaField("updated_ts", "TIMESTAMP"),
        bigquery.SchemaField("_spark_run_id", "STRING"),
    ]
    table = bigquery.Table(table_ref, schema=schema)
    table.clustering_fields = ["customer_token", "customer_id"]
    table.description = "Restricted raw PII vault protected by Fine-Grained Policy Tags"
    table.labels = {"owner": "security", "classification": "restricted_pii"}
    try:
        client.get_table(table_ref)
    except Exception:
        client.create_table(table)
        print(f"Created {table_ref} with restricted_pii policy tags")


def run_sql_file(client: bigquery.Client, sql_path: str, params: list[bigquery.ScalarQueryParameter] = None):
    with open(sql_path, "r", encoding="utf-8") as f:
        sql_text = f.read()
    job_config = bigquery.QueryJobConfig(query_parameters=params or [])
    print(f"Executing SQL: {sql_path}")
    job = client.query(sql_text, job_config=job_config)
    job.result()


def check_items_present(raw_bucket: str, target_date: str) -> bool:
    sc = storage.Client()
    return sc.bucket(raw_bucket).blob(f"order_items/dt={target_date}/_SUCCESS").exists()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-id", required=True)
    parser.add_argument("--target-date", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--policy-tag-id", required=True)
    parser.add_argument("--sql-dir", default="sql")
    parser.add_argument("--force-status", default="")
    args = parser.parse_args()

    proc_b = f"gs://{args.project_id}-processed"
    raw_b = f"gs://{args.project_id}-raw"

    # 1. Load staging tables from processed Parquet & _vault_staging
    run_bq_load(args.project_id, "staging.orders_enriched", f"{proc_b}/orders_enriched/order_date=*/*.parquet", f"{proc_b}/orders_enriched")
    run_bq_load(args.project_id, "staging.order_items_enriched", f"{proc_b}/order_items_enriched/order_date=*/*.parquet", f"{proc_b}/order_items_enriched")
    run_bq_load(args.project_id, "staging.customers_tokenized", f"{proc_b}/customers_tokenized/dt={args.target_date}/*.parquet")
    run_bq_load(args.project_id, "staging.products_clean", f"{proc_b}/products_clean/dt={args.target_date}/*.parquet")
    run_bq_load(args.project_id, "staging.pii_vault_staging", f"{raw_b}/_vault_staging/dt={args.target_date}/*.parquet")

    bq = bigquery.Client(project=args.project_id)

    # 2. DDL + Policy Tags + SCD2/MERGE + DQ Gates + 8 Marts
    run_sql_file(bq, os.path.join(args.sql_dir, "00_ddl.sql"))
    ensure_vault_table_with_policy_tag(bq, args.project_id, args.policy_tag_id)
    run_sql_file(bq, os.path.join(args.sql_dir, "01_curated_merge.sql"))
    run_sql_file(
        bq,
        os.path.join(args.sql_dir, "02_dq_gates.sql"),
        [
            bigquery.ScalarQueryParameter("run_id", "STRING", args.run_id),
            bigquery.ScalarQueryParameter("target_date", "STRING", args.target_date),
        ],
    )
    run_sql_file(
        bq,
        os.path.join(args.sql_dir, "03_marts.sql"),
        [bigquery.ScalarQueryParameter("run_date", "STRING", args.target_date)],
    )

    # 3. Record PROVISIONAL vs FINAL dataset status for status-api
    is_final = check_items_present(f"{args.project_id}-raw", args.target_date)
    status = args.force_status or ("FINAL" if is_final else "PROVISIONAL")
    cnt_row = list(bq.query(f"SELECT COUNT(*) AS cnt FROM `curated.fact_orders` WHERE order_date = DATE('{args.target_date}')").result())[0]

    for ds in ["orders_enriched", "daily_sales_by_region"]:
        bq.query(
            """
            INSERT INTO `ops.dataset_status`
              (dataset_name, partition_date, status, last_refresh_ts, row_count, dq_status, run_id)
            VALUES (@ds, DATE(@dt), @st, CURRENT_TIMESTAMP(), @cnt, 'PASS', @rid)
            """,
            job_config=bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("ds", "STRING", ds),
                    bigquery.ScalarQueryParameter("dt", "STRING", args.target_date),
                    bigquery.ScalarQueryParameter("st", "STRING", status),
                    bigquery.ScalarQueryParameter("cnt", "INT64", cnt_row["cnt"]),
                    bigquery.ScalarQueryParameter("rid", "STRING", args.run_id),
                ]
            ),
        ).result()

    print(f"BigQuery pipeline complete: target_date={args.target_date}, status={status}, rows={cnt_row['cnt']}")


if __name__ == "__main__":
    main()

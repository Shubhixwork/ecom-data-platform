import argparse
import os
from google.cloud import bigquery, storage


def load_parquet_prefix(
    bq: bigquery.Client,
    sc: storage.Client,
    bucket_name: str,
    prefix: str,
    table_id: str,
    hive_prefix: str = "",
):
    uris = [
        f"gs://{bucket_name}/{b.name}"
        for b in sc.list_blobs(bucket_name, prefix=prefix)
        if b.name.endswith(".parquet")
    ]
    if not uris:
        raise RuntimeError(f"No .parquet files found under gs://{bucket_name}/{prefix}")

    cfg = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    if hive_prefix:
        hive_opts = bigquery.HivePartitioningOptions()
        hive_opts.mode = "AUTO"
        hive_opts.source_uri_prefix = hive_prefix
        cfg.hive_partitioning = hive_opts

    print(f"Loading {len(uris)} parquet file(s) from gs://{bucket_name}/{prefix} -> {table_id}")
    bq.load_table_from_uri(uris, table_id, job_config=cfg).result()


def ensure_vault_table(bq: bigquery.Client, project_id: str, policy_tag_id: str):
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
    tbl = bigquery.Table(table_ref, schema=schema)
    tbl.clustering_fields = ["customer_token", "customer_id"]
    tbl.description = "Restricted raw PII vault protected by Policy Tags"
    try:
        bq.get_table(table_ref)
    except Exception:
        bq.create_table(tbl)


def run_sql_file(bq: bigquery.Client, path: str, params=None):
    with open(path, "r", encoding="utf-8") as f:
        sql = f.read()
    print(f"Running {path}")
    bq.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params or [])).result()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--project-id", required=True)
    p.add_argument("--target-date", required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--policy-tag-id", required=True)
    p.add_argument("--sql-dir", default="sql")
    p.add_argument("--force-status", default="")
    args = p.parse_args()

    bq = bigquery.Client(project=args.project_id, location="us-central1")
    sc = storage.Client(project=args.project_id)
    proc_b = f"{args.project_id}-processed"
    raw_b = f"{args.project_id}-raw"

    load_parquet_prefix(bq, sc, proc_b, "orders_enriched/", f"{args.project_id}.staging.orders_enriched", f"gs://{proc_b}/orders_enriched")
    load_parquet_prefix(bq, sc, proc_b, "order_items_enriched/", f"{args.project_id}.staging.order_items_enriched", f"gs://{proc_b}/order_items_enriched")
    load_parquet_prefix(bq, sc, proc_b, f"customers_tokenized/dt={args.target_date}/", f"{args.project_id}.staging.customers_tokenized")
    load_parquet_prefix(bq, sc, proc_b, f"products_clean/dt={args.target_date}/", f"{args.project_id}.staging.products_clean")
    load_parquet_prefix(bq, sc, raw_b, f"_vault_staging/dt={args.target_date}/", f"{args.project_id}.staging.pii_vault_staging")

    # Ensure additive drift column always exists before SCD2 MERGE
    bq.query(f"ALTER TABLE `{args.project_id}.staging.customers_tokenized` ADD COLUMN IF NOT EXISTS loyalty_tier STRING").result()

    run_sql_file(bq, os.path.join(args.sql_dir, "00_ddl.sql"))
    ensure_vault_table(bq, args.project_id, args.policy_tag_id)
    run_sql_file(bq, os.path.join(args.sql_dir, "01_curated_merge.sql"))
    run_sql_file(bq, os.path.join(args.sql_dir, "02_dq_gates.sql"), [
        bigquery.ScalarQueryParameter("run_id", "STRING", args.run_id),
        bigquery.ScalarQueryParameter("target_date", "STRING", args.target_date),
    ])
    run_sql_file(bq, os.path.join(args.sql_dir, "03_marts.sql"))

    items_ready = sc.bucket(raw_b).blob(f"order_items/dt={args.target_date}/_SUCCESS").exists()
    status = args.force_status or ("FINAL" if items_ready else "PROVISIONAL")
    cnt = list(bq.query(f"SELECT COUNT(*) AS c FROM `{args.project_id}.curated.fact_orders` WHERE order_date=DATE('{args.target_date}')").result())[0]["c"]

    for ds in ["orders_enriched", "daily_sales_by_region"]:
        bq.query(
            f"INSERT INTO `{args.project_id}.ops.dataset_status` VALUES (@ds, DATE(@dt), @st, CURRENT_TIMESTAMP(), @cnt, 'PASS', @rid)",
            job_config=bigquery.QueryJobConfig(query_parameters=[
                bigquery.ScalarQueryParameter("ds", "STRING", ds),
                bigquery.ScalarQueryParameter("dt", "STRING", args.target_date),
                bigquery.ScalarQueryParameter("st", "STRING", status),
                bigquery.ScalarQueryParameter("cnt", "INT64", cnt),
                bigquery.ScalarQueryParameter("rid", "STRING", args.run_id),
            ]),
        ).result()
    print(f"BigQuery pipeline complete: status={status}, rows={cnt}")


if __name__ == "__main__":
    main()

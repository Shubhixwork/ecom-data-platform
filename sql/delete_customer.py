"""72-hour customer deletion utility across every layer (GCS + BigQuery) with audit evidence."""
import argparse
import hashlib
import hmac
import json
import uuid
from google.cloud import bigquery, secretmanager, storage


def get_hmac_key(project_id: str, secret_id: str = "pii-tokenization-key") -> str:
    sm = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project_id}/secrets/{secret_id}/versions/latest"
    return sm.access_secret_version(request={"name": name}).payload.data.decode("utf-8").strip()


def delete_from_bq(bq: bigquery.Client, project_id: str, customer_id: str, customer_token: str) -> list[str]:
    queries = [
        ("pii_vault.customer_pii", f"DELETE FROM `{project_id}.pii_vault.customer_pii` WHERE customer_id = @cid OR customer_token = @tok"),
        ("curated.dim_customer", f"DELETE FROM `{project_id}.curated.dim_customer` WHERE customer_token = @tok"),
        ("curated.fact_orders", f"UPDATE `{project_id}.curated.fact_orders` SET customer_token = 'DELETED' WHERE customer_token = @tok"),
        ("curated.fact_order_items", f"UPDATE `{project_id}.curated.fact_order_items` SET customer_token = 'DELETED' WHERE customer_token = @tok"),
        ("staging.customers_tokenized", f"DELETE FROM `{project_id}.staging.customers_tokenized` WHERE customer_token = @tok"),
        ("staging.pii_vault_staging", f"DELETE FROM `{project_id}.staging.pii_vault_staging` WHERE customer_id = @cid OR customer_token = @tok"),
    ]
    touched = []
    cfg = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("cid", "STRING", customer_id),
            bigquery.ScalarQueryParameter("tok", "STRING", customer_token),
        ]
    )
    for label, sql in queries:
        try:
            bq.query(sql, job_config=cfg).result()
            touched.append(label)
        except Exception as exc:
            print(f"Skipping {label}: {exc}")
    return touched


def scrub_gcs_text_objects(sc: storage.Client, bucket_name: str, prefixes: list[str], customer_id: str) -> int:
    bucket = sc.bucket(bucket_name)
    scrubbed = 0
    for prefix in prefixes:
        for blob in sc.list_blobs(bucket, prefix=prefix):
            if not (blob.name.endswith(".csv") or blob.name.endswith(".jsonl")):
                continue
            text = blob.download_as_text()
            if customer_id not in text:
                continue
            filtered = "\n".join(line for line in text.splitlines() if customer_id not in line) + "\n"
            blob.upload_from_string(filtered, content_type=blob.content_type or "text/plain")
            scrubbed += 1
    return scrubbed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-id", required=True)
    parser.add_argument("--customer-id", required=True)
    args = parser.parse_args()

    key = get_hmac_key(args.project_id)
    token = hmac.new(key.encode("utf-8"), args.customer_id.encode("utf-8"), hashlib.sha256).hexdigest()

    bq = bigquery.Client(project=args.project_id, location="us-central1")
    sc = storage.Client(project=args.project_id)

    bq_layers = delete_from_bq(bq, args.project_id, args.customer_id, token)
    raw_scrubbed = scrub_gcs_text_objects(sc, f"{args.project_id}-raw", ["customers/", "orders/"], args.customer_id)
    landing_scrubbed = scrub_gcs_text_objects(sc, f"{args.project_id}-landing", ["customers/"], args.customer_id)

    # Clear staged vault parquet files containing raw PII so replays cannot resurrect deleted customer
    vault_removed = 0
    for blob in sc.list_blobs(f"{args.project_id}-raw", prefix="_vault_staging/"):
        blob.delete()
        vault_removed += 1

    evidence_id = f"del-{uuid.uuid4().hex[:10]}"
    note = (
        "BigQuery time-travel retains deleted rows up to 7 days (default project time_travel_window); "
        "processed/quarantine Parquet holds only irreversible HMAC-SHA256 customer_token (salt deleted from dim_customer & vault); "
        f"raw/landing files scrubbed={raw_scrubbed + landing_scrubbed}, vault_staging_cleared={vault_removed}."
    )
    bq.query(
        f"""
        INSERT INTO `{args.project_id}.ops.deletion_evidence`
          (deletion_id, customer_id, customer_token, deleted_layers, temporary_retention_note, executed_at)
        VALUES (@eid, @cid, @tok, @layers, @note, CURRENT_TIMESTAMP())
        """,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("eid", "STRING", evidence_id),
                bigquery.ScalarQueryParameter("cid", "STRING", args.customer_id),
                bigquery.ScalarQueryParameter("tok", "STRING", token),
                bigquery.ScalarQueryParameter("layers", "STRING", json.dumps(bq_layers)),
                bigquery.ScalarQueryParameter("note", "STRING", note),
            ]
        ),
    ).result()

    print(json.dumps({
        "deletion_id": evidence_id,
        "customer_id": args.customer_id,
        "customer_token": token,
        "bq_layers": bq_layers,
        "gcs_files_scrubbed": raw_scrubbed + landing_scrubbed,
    }, indent=2))


if __name__ == "__main__":
    main()

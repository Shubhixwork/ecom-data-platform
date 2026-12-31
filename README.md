# E-Commerce Data Platform on GCP

End-to-end governed data platform on Google Cloud:
`orders-api` & `file-generator` (Cloud Run) -> GCS (`landing` / `raw`) -> `orders-extractor` (Cloud Run Job) -> PySpark (Dataproc) -> GCS (`processed` / `quarantine`) -> BigQuery (`staging` -> `curated` SCD2 + `MERGE` -> `marts` + `pii_vault`) -> `status-api` & `pii-lookup` (Cloud Run), orchestrated by Airflow on GCE and managed 100% via Terraform.

## Quick Setup, Replay & Teardown (<20 Minutes)
- **Deploy everything:** `make deploy`
- **Run unit tests:** `make test`
- **Replay a date from raw:** `make replay DATE=2026-12-30`
- **Process 72h deletion:** `make delete-customer CUSTOMER_ID=CUST-000099`
- **Teardown all resources:** `make teardown`

## BigQuery Table Catalogue
| Table / View | Grain | Partition / Cluster | Load Pattern |
| :--- | :--- | :--- | :--- |
| `curated.dim_customer` | `customer_token + valid_from` | Cluster: `customer_token, is_current` | SCD Type 2 + inferred-member fixup |
| `curated.dim_product` | `product_id + valid_from` | Cluster: `product_id, is_current` | SCD Type 2 + inferred-member fixup |
| `curated.fact_orders` | `order_id` | Partition: `order_date` / Cluster: `customer_token, order_id` | Idempotent `MERGE` (guarded by `updated_ts`) |
| `curated.fact_order_items` | `order_id + item_id` | Partition: `order_date` / Cluster: `product_id, order_id` | Idempotent `MERGE` |
| `pii_vault.customer_pii` | `customer_token` | Cluster: `customer_token, customer_id` | `MERGE` + Policy Tag `restricted_pii` |
| `ops.dataset_status` | `dataset_name + partition_date + run_id` | Partition: `partition_date` | Append per pipeline run |
| `ops.dq_results` | `run_id + check_name` | Partition: `target_date` | Append 7 BigQuery gate checks |

## Design Decisions & Trade-offs
- **Airflow on GCE vs Cloud Composer:** Self-hosted Airflow in Docker on `e2-medium` boots in ~3 minutes (~$1/day) vs 25+ minutes for Composer, keeping full re-deploy well under 20 minutes.
- **Skew & Joins (`CUST-000001` = 5% of orders):** PySpark broadcast-joins `customers` (200k rows), `products` (5k rows), and `fx_rates`, enables `spark.sql.adaptive.skewJoin.enabled=true`, and salts `CUST-000001` (`crc32(order_id) % 10`) to prevent reducer skew.
- **PII & Encryption:** Keyed `HMAC-SHA256` token (`pii-tokenization-key` in Secret Manager); raw PII never leaves `raw/` except into `pii_vault` protected by Data Catalog Policy Tags (`restricted_pii`) and Data Access audit logs. At enterprise scale, GCS/BQ default Google-managed encryption can be swapped to CMEK (`Cloud KMS`) per bucket/dataset without pipeline changes.
- **At 100x Scale:** Replace embedded SQLite in `orders-api` with Cloud SQL/Spanner, switch ephemeral single-node Dataproc to autoscaling Dataproc Serverless + Iceberg/BigLake, and stream `orders` via Pub/Sub + Dataflow into BigQuery Storage Write API.
- **Actual GCP Spend:** <$2 USD on Free Trial credit (scale-to-zero Cloud Run, single-node ephemeral Dataproc, BigQuery free tier, and `e2-medium` Airflow VM).

## Architecture Diagram
```mermaid
flowchart LR
  API["orders-api / file-generator (Cloud Run)"] --> GCS1["GCS landing / raw"]
  GCS1 --> EXT["orders-extractor (Cloud Run Job)"]
  EXT --> SPK["PySpark (Dataproc)"]
  SPK --> GCS2["GCS processed / quarantine"]
  GCS2 --> BQ["BigQuery (staging -> curated SCD2 -> marts + pii_vault)"]
  BQ --> SRV["status-api / pii-lookup (Cloud Run)"]
  AF["Airflow (GCE Docker)"] -.-> EXT & SPK & BQ
```

## Assumptions & Known Limitations
- **Assumptions:** Upstream `orders-api` timestamps are UTC; daily batch cut-off is 06:00 UTC with a 6-hour reconciliation grace window; `CUST-000001` skew (~5%) fits salted + broadcast joins.
- **Known Limitations:** `orders-api` uses embedded SQLite with GCS-persisted mutations to stay near $0 instead of Cloud SQL; Airflow runs single-node LocalExecutor on GCE rather than Cloud Composer to meet the <20-minute re-deploy constraint; `pii-lookup` IAM uses service-account impersonation in the sandbox project (mapped to Google Groups in enterprise IAM).

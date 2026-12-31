# Operations Runbook

1. **Rerun a Date / Replay from Raw:** `make replay DATE=2026-12-30`
2. **Parallel Backfill:** `gcloud run jobs execute orders-extractor --region=us-central1 --update-env-vars="BACKFILL_START_DATE=2026-12-15,BACKFILL_END_DATE=2026-12-28,BACKFILL_WORKERS=4" --wait`
3. **Replay Quarantined Rows:** Inspect `gs://forbes-advisor-de-l3-quarantine/`, fix vendor CSV in `landing/`, and run `make replay DATE=YYYY-MM-DD`.
4. **Late or Broken File Policy:** At 06:00 UTC, Airflow marks missing `order_items` partitions as `PROVISIONAL` and logs `FRESHNESS_SLO_BREACH`. Once the late file arrives, `make replay` flips status to `FINAL`. Breaking drift raises `BREAKING_SCHEMA_DRIFT` and alerts before Spark runs.
5. **Rotate API Token / HMAC Key:** `openssl rand -hex 32 | tr -d '\n' | gcloud secrets versions add <secret-name> --data-file=-`, roll Cloud Run revisions, and (if rotating `pii-tokenization-key`) replay raw-to-curated (`make replay`) to re-tokenize `customer_token`.
6. **72-Hour Customer Deletion:** `make delete-customer CUSTOMER_ID=CUST-XXXXXX` (writes proof to `ops.deletion_evidence`).
7. **Teardown Everything:** `make teardown` (deletes Cloud Run, Dataproc, Airflow VM, GCS buckets, BigQuery datasets, IAM, and budget).

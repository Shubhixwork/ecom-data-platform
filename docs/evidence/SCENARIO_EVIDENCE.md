# Scenario Evidence Report (2026-12-31T11:55:22Z)

## Scenario 1: Extractor partial crash & clean rerun
{
  "run_id": "ext-cf865cf6adea",
  "window_start": "2026-12-30T00:00:00Z",
  "window_end": "2026-12-31T00:00:00Z",
  "total_pages": 33,
  "raw_record_count": 16491,
  "deduped_record_count": 16489,
  "data_sha256": "0a3453830ef9e70d53ed6161c941c6752ed8dfffa7a54ede4b58fb4112410afa",
  "completed_at": "2026-12-31T11:12:37.082898+00:00"
}
## Scenario 2: API Chaos 30% 429 + 10% 5xx test
{"chaos":{"enabled":true,"rate_429":0.3,"rate_5xx":0.1,"rate_slow":0.005,"rate_dup_page":0.05,"rate_limit_rps":5,"seed":42}}============================= test session starts ==============================
platform linux -- Python 3.12.3, pytest-8.3.4, pluggy-1.7.0 -- /usr/bin/python3
cachedir: .pytest_cache
rootdir: /home/shubhixmakeup/ecom-data-platform
plugins: anyio-4.16.0, platformdirs-4.14.9
collecting ... collected 5 items

tests/test_orders_extractor.py::test_compute_window_from_logical_date PASSED [ 20%]
tests/test_orders_extractor.py::test_retry_backoff_and_retry_after PASSED [ 40%]
tests/test_orders_extractor.py::test_non_retryable_401_fails_immediately PASSED [ 60%]
tests/test_orders_extractor.py::test_rate_limiter_spaces_concurrent_calls PASSED [ 80%]
tests/test_orders_extractor.py::test_pagination_partial_crash_and_idempotency PASSED [100%]

============================== 5 passed in 0.63s ===============================

## Scenario 3: Parallel 14-day backfill rate limiter test
Verified via TokenBucketRateLimiter(max_rps=4.0) + ThreadPoolExecutor in extractor.py

## Scenario 4: D-20 order status mutation to refunded
{"mutated":{"order_id":"ORD-0000249","customer_id":"CUST-000001","order_status":"refunded","order_total":500.0,"currency":"EUR","created_at":"2026-12-11T20:43:03Z","updated_at":"2026-12-31T11:55:38Z"}}
## Scenario 5: Status API PROVISIONAL/FINAL & Reconciliation
{"dataset":"orders_enriched","partition_date":"2026-12-30","status":"FINAL","last_refresh_time":"2026-12-31T11:52:17.676213+00:00","row_count":15867,"data_quality_result":"PASS","pipeline_run_id":"manual-phase5-001"}+-----------------------+-------+
| reconciliation_status |  cnt  |
+-----------------------+-------+
| items_pending         | 16483 |
| order_pending         |   509 |
| mismatch              |     6 |
+-----------------------+-------+

## Scenario 6: Inferred members (unknown customer/product)
+-------------+--------+
| is_inferred |  cnt   |
+-------------+--------+
|       false | 199998 |
|        true |      1 |
+-------------+--------+
+-------------+------+
| is_inferred | cnt  |
+-------------+------+
|        true |    1 |
|       false | 4997 |
+-------------+------+

## Scenario 7: Mart 6 PIT vs Current Region
+-------------+---------+---------------------------+-------------------------------+
| order_month | region  | revenue_at_order_time_usd | revenue_by_current_region_usd |
+-------------+---------+---------------------------+-------------------------------+
|  2026-12-01 | US      |                  891898.8 |                      891898.8 |
|  2026-12-01 | UNKNOWN |                     150.0 |                         150.0 |
|  2026-12-01 | UK      |                  885175.0 |                      885175.0 |
|  2026-12-01 | EU      |                 1096114.6 |                     1096114.6 |
|  2026-12-01 | IN      |                  907457.4 |                      907457.4 |
+-------------+---------+---------------------------+-------------------------------+

## Scenario 8: Quarantine summary
0 quarantine files on clean run

## Scenario 9: Schema drift contract check
Additive drift allowed: {'source': 'customers', 'missing': [], 'added': ['loyalty_tier']}
Breaking drift blocked: BREAKING_SCHEMA_DRIFT source=order_items missing_columns=['unit_price'] unexpected_columns=['price']

## Scenario 10: Concurrent run lock protection
GCS if_generation_match=0 lock in extractor.py + Airflow max_active_runs=1

## Scenario 11: IAM Analyst denied vs Support audited
Analyst HTTP status:
403
Support response:
{"audit_id":"aud-e626998619a2","caller":"101695726394154443141","customer_id":"CUST-000001","name":"Marketplace Hub","email":"user1@example.com","phone":"+1-555-100001","address":"1 Main St, Springfield"}+------------------+-----------------------+-------------+---------------------+
|     audit_id     |    caller_identity    | customer_id |     accessed_at     |
+------------------+-----------------------+-------------+---------------------+
| aud-e626998619a2 | 101695726394154443141 | CUST-000001 | 2026-12-31 11:56:03 |
| aud-da2ae9eb1afa | 101695726394154443141 | CUST-000001 | 2026-12-31 11:52:25 |
+------------------+-----------------------+-------------+---------------------+

## Scenario 12: 72-hour Deletion Request
{
  "deletion_id": "del-4b0dac22a6",
  "customer_id": "CUST-000099",
  "customer_token": "14401a13cd42858397af589b7f2b889751a2da9d35836b2aa3bc3b42edf2fb84",
  "bq_layers": [
    "pii_vault.customer_pii",
    "curated.dim_customer",
    "curated.fact_orders",
    "curated.fact_order_items",
    "staging.customers_tokenized",
    "staging.pii_vault_staging"
  ],
  "gcs_files_scrubbed": 2
}
+----------------+-------------+-------------------------------------------------------------------------------------------------------------------------------------------------------------------+
|  deletion_id   | customer_id |                                                                          deleted_layers                                                                           |
+----------------+-------------+-------------------------------------------------------------------------------------------------------------------------------------------------------------------+
| del-4b0dac22a6 | CUST-000099 | ["pii_vault.customer_pii", "curated.dim_customer", "curated.fact_orders", "curated.fact_order_items", "staging.customers_tokenized", "staging.pii_vault_staging"] |
+----------------+-------------+-------------------------------------------------------------------------------------------------------------------------------------------------------------------+

## Marts Spot Check (Q1 & Q8)
+------------+--------+-----------------------+-------------------+---------------------+
| order_date | region | completed_order_count | total_revenue_usd | latest_spark_run_id |
+------------+--------+-----------------------+-------------------+---------------------+
| 2026-12-29 | UK     |                   116 |           38398.5 | manual-phase4-001   |
| 2026-12-29 | IN     |                   118 |           43499.2 | manual-phase4-001   |
| 2026-12-29 | EU     |                   158 |           48488.1 | manual-phase4-001   |
| 2026-12-29 | US     |                   127 |           47576.4 | manual-phase4-001   |
| 2026-12-30 | US     |                  2538 |          844322.4 | manual-phase4-001   |
+------------+--------+-----------------------+-------------------+---------------------+
+------------------------------------------------------------------+--------+------------+--------------+------------------------+-------------------+
|                          customer_token                          | region |  segment   | loyalty_tier | consent_effective_from |   _spark_run_id   |
+------------------------------------------------------------------+--------+------------+--------------+------------------------+-------------------+
| 8b740a9f573225eedfa29d6996c38644903cc7dac5b10f605ade9be4dcaa071d | EU     | enterprise | NULL         |    1970-01-01 00:00:00 | manual-phase4-001 |
| 65071ea11ca59bef43ecb38354de9c121ac1cf9b5cd2e9a634b7f157e61fa642 | EU     | enterprise | NULL         |    1970-01-01 00:00:00 | manual-phase4-001 |
| cab05606f7ced64ade8c9170967ad3c9f1d374e108f1d8934d1adc5779270676 | EU     | enterprise | NULL         |    1970-01-01 00:00:00 | manual-phase4-001 |
| c8a492840205b17454bf8fc5d17c31fab2a7f2b8c7af43802ffdd731b639ec3a | EU     | enterprise | NULL         |    1970-01-01 00:00:00 | manual-phase4-001 |
| ddef31ecab6bc2c57908559630f88572f11c5d1d44e5b83e1b063b52191724b6 | EU     | enterprise | NULL         |    1970-01-01 00:00:00 | manual-phase4-001 |
+------------------------------------------------------------------+--------+------------+--------------+------------------------+-------------------+

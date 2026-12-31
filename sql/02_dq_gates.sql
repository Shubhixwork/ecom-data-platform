DECLARE v_run_id STRING DEFAULT @run_id;
DECLARE v_target_date DATE DEFAULT DATE(@target_date);
DECLARE v_now TIMESTAMP DEFAULT CURRENT_TIMESTAMP();

CREATE TEMP TABLE dq_checks AS
-- 1. Uniqueness on fact_orders
SELECT 'fact_orders_unique_pk' AS check_name,
  COUNT(*) AS failed_count,
  'Duplicate order_id count' AS details
FROM (SELECT order_id FROM `curated.fact_orders` GROUP BY order_id HAVING COUNT(*) > 1)
UNION ALL
-- 2. Not-null critical keys
SELECT 'fact_orders_not_null',
  COUNTIF(order_id IS NULL OR reconciliation_status IS NULL),
  'Null order_id or reconciliation_status'
FROM `curated.fact_orders`
UNION ALL
-- 3. Range check (non-negative USD amounts)
SELECT 'fact_orders_positive_totals',
  COUNTIF(order_total_usd < 0),
  'Negative order_total_usd rows'
FROM `curated.fact_orders`
UNION ALL
-- 4. Referential integrity (every order customer_token exists in dim_customer)
SELECT 'ri_orders_to_dim_customer',
  COUNT(*),
  'Orders missing matching dim_customer row'
FROM `curated.fact_orders` O
LEFT JOIN `curated.dim_customer` C
  ON O.customer_token = C.customer_token AND C.is_current = TRUE
WHERE O.customer_token IS NOT NULL AND C.customer_token IS NULL
UNION ALL
-- 5. Reconciliation visibility check (no unknown status)
SELECT 'reconciliation_valid_status',
  COUNTIF(reconciliation_status NOT IN ('matched', 'mismatch', 'items_pending', 'order_pending')),
  'Invalid reconciliation_status'
FROM `curated.fact_orders`
UNION ALL
-- 6. Freshness check (target date has orders loaded)
SELECT 'freshness_target_date_present',
  IF((SELECT COUNT(*) FROM `curated.fact_orders` WHERE order_date = v_target_date) > 0, 0, 1),
  CONCAT('Zero orders loaded for ', CAST(v_target_date AS STRING))
UNION ALL
-- 7. Volume anomaly check (orders on target_date > 0 and < 500k)
SELECT 'volume_anomaly_target_date',
  IF((SELECT COUNT(*) FROM `curated.fact_orders` WHERE order_date = v_target_date) BETWEEN 1 AND 500000, 0, 1),
  'Target date row volume out of expected bounds';

INSERT INTO `ops.dq_results` (run_id, target_date, check_name, status, failed_count, details, checked_at)
SELECT
  v_run_id,
  v_target_date,
  check_name,
  IF(failed_count = 0, 'PASS', 'FAIL') AS status,
  failed_count,
  details,
  v_now
FROM dq_checks;

IF EXISTS (SELECT 1 FROM dq_checks WHERE failed_count > 0) THEN
  RAISE USING MESSAGE = 'BigQuery DQ Gate FAILED — see ops.dq_results for details';
END IF;

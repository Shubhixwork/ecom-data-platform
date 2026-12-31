-- Query 1: Daily completed-order count and USD revenue by region
CREATE OR REPLACE VIEW `marts.mart_01_daily_sales_by_region`
OPTIONS(
  description="Q1: Daily completed-order count and USD revenue by point-in-time customer region",
  labels=[("owner", "finance_ops"), ("classification", "analytics")]
) AS
SELECT
  O.order_date,
  COALESCE(C.region, 'UNKNOWN') AS region,
  COUNT(DISTINCT O.order_id) AS completed_order_count,
  ROUND(SUM(O.order_total_usd), 2) AS total_revenue_usd,
  MAX(O._spark_run_id) AS latest_spark_run_id
FROM `curated.fact_orders` O
LEFT JOIN `curated.dim_customer` C
  ON O.customer_token = C.customer_token
 AND O.created_ts >= C.valid_from
 AND O.created_ts < C.valid_to
WHERE O.order_status = 'completed'
GROUP BY O.order_date, region;

-- Query 2: Customers with more than five orders in the last 30 days
CREATE OR REPLACE TABLE `marts.mart_02_frequent_customers_30d`
OPTIONS(description="Q2: Tokenized customers with >5 orders in last 30 days", labels=[("owner","analytics"),("classification","analytics")]) AS
WITH ref AS (SELECT COALESCE(MAX(order_date), CURRENT_DATE('UTC')) AS run_dt FROM `curated.fact_orders`)
SELECT O.customer_token, ref.run_dt AS as_of_run_date, COUNT(DISTINCT O.order_id) AS order_count_30d, ROUND(SUM(O.order_total_usd),2) AS total_spend_usd_30d
FROM `curated.fact_orders` O CROSS JOIN ref
WHERE O.customer_token IS NOT NULL AND O.order_status!='cancelled' AND O.order_date BETWEEN DATE_SUB(ref.run_dt, INTERVAL 29 DAY) AND ref.run_dt
GROUP BY 1, 2 HAVING COUNT(DISTINCT O.order_id) > 5;

-- Query 3: Daily revenue growth compared with previous day (correct when a day has no orders)
CREATE OR REPLACE VIEW `marts.mart_03_daily_revenue_growth`
OPTIONS(
  description="Q3: Complete calendar daily USD revenue and day-over-day growth (handles zero-order days)",
  labels=[("owner", "finance_ops"), ("classification", "analytics")]
) AS
WITH bounds AS (
  SELECT
    COALESCE(MIN(order_date), CURRENT_DATE()) AS min_dt,
    COALESCE(MAX(order_date), CURRENT_DATE()) AS max_dt
  FROM `curated.fact_orders`
  WHERE order_status = 'completed'
),
calendar AS (
  SELECT dt AS order_date
  FROM bounds, UNNEST(GENERATE_DATE_ARRAY(min_dt, max_dt)) AS dt
),
daily_rev AS (
  SELECT
    order_date,
    ROUND(SUM(order_total_usd), 2) AS revenue_usd
  FROM `curated.fact_orders`
  WHERE order_status = 'completed'
  GROUP BY order_date
),
joined AS (
  SELECT
    C.order_date,
    COALESCE(D.revenue_usd, 0.0) AS revenue_usd,
    LAG(COALESCE(D.revenue_usd, 0.0)) OVER (ORDER BY C.order_date) AS prev_day_revenue_usd
  FROM calendar C
  LEFT JOIN daily_rev D ON C.order_date = D.order_date
)
SELECT
  order_date,
  revenue_usd,
  prev_day_revenue_usd,
  ROUND(revenue_usd - prev_day_revenue_usd, 2) AS revenue_diff_usd,
  SAFE_DIVIDE(revenue_usd - prev_day_revenue_usd, NULLIF(prev_day_revenue_usd, 0.0)) AS revenue_growth_pct
FROM joined;

-- Query 4: Top 10 products by revenue per month, with ties handled (DENSE_RANK)
CREATE OR REPLACE VIEW `marts.mart_04_top_products_monthly`
OPTIONS(
  description="Q4: Top 10 products by completed USD revenue per month with ties preserved via DENSE_RANK",
  labels=[("owner", "analytics"), ("classification", "analytics")]
) AS
WITH prod_monthly AS (
  SELECT
    DATE_TRUNC(I.order_date, MONTH) AS order_month,
    I.product_id,
    COALESCE(P.product_name, I.product_id) AS product_name,
    COALESCE(P.category, 'UNKNOWN') AS category,
    ROUND(SUM(I.line_total_usd), 2) AS revenue_usd
  FROM `curated.fact_order_items` I
  INNER JOIN `curated.fact_orders` O
    ON I.order_id = O.order_id AND O.order_status = 'completed'
  LEFT JOIN `curated.dim_product` P
    ON I.product_id = P.product_id AND P.is_current = TRUE
  GROUP BY order_month, I.product_id, product_name, category
),
ranked AS (
  SELECT
    *,
    DENSE_RANK() OVER (PARTITION BY order_month ORDER BY revenue_usd DESC) AS revenue_rank
  FROM prod_monthly
)
SELECT * FROM ranked WHERE revenue_rank <= 10;

-- Query 5: Reconciliation mismatches (including missing items / missing orders, excluding 6h grace window)
CREATE OR REPLACE VIEW `marts.mart_05_reconciliation_mismatches`
OPTIONS(
  description="Q5: Unreconciled orders/items outside the 6-hour arrival grace window",
  labels=[("owner", "finance_ops"), ("classification", "analytics")]
) AS
SELECT
  order_id,
  order_date,
  reconciliation_status,
  order_total,
  items_total,
  item_count,
  created_ts,
  updated_ts,
  items_updated_ts
FROM `curated.fact_orders`
WHERE reconciliation_status != 'matched'
  AND COALESCE(updated_ts, items_updated_ts) < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 6 HOUR);

-- Query 6: Monthly revenue by customer region at order time (PIT) alongside current region
CREATE OR REPLACE VIEW `marts.mart_06_monthly_rev_pit_vs_current_region`
OPTIONS(
  description="Q6: Monthly completed USD revenue by point-in-time region vs current region",
  labels=[("owner", "finance_ops"), ("classification", "analytics")]
) AS
WITH enriched AS (
  SELECT
    DATE_TRUNC(O.order_date, MONTH) AS order_month,
    COALESCE(C_PIT.region, 'UNKNOWN') AS region_at_order_time,
    COALESCE(C_CUR.region, 'UNKNOWN') AS current_region,
    O.order_total_usd
  FROM `curated.fact_orders` O
  LEFT JOIN `curated.dim_customer` C_PIT
    ON O.customer_token = C_PIT.customer_token
   AND O.created_ts >= C_PIT.valid_from
   AND O.created_ts < C_PIT.valid_to
  LEFT JOIN `curated.dim_customer` C_CUR
    ON O.customer_token = C_CUR.customer_token
   AND C_CUR.is_current = TRUE
  WHERE O.order_status = 'completed'
)
SELECT
  COALESCE(PIT.order_month, CUR.order_month) AS order_month,
  COALESCE(PIT.region, CUR.region) AS region,
  COALESCE(PIT.pit_revenue_usd, 0.0) AS revenue_at_order_time_usd,
  COALESCE(CUR.cur_revenue_usd, 0.0) AS revenue_by_current_region_usd
FROM (
  SELECT order_month, region_at_order_time AS region, ROUND(SUM(order_total_usd), 2) AS pit_revenue_usd
  FROM enriched GROUP BY 1, 2
) PIT
FULL OUTER JOIN (
  SELECT order_month, current_region AS region, ROUND(SUM(order_total_usd), 2) AS cur_revenue_usd
  FROM enriched GROUP BY 1, 2
) CUR
ON PIT.order_month = CUR.order_month AND PIT.region = CUR.region;

-- Query 7: 30-day rolling repeat-purchase rate by customer segment
CREATE OR REPLACE VIEW `marts.mart_07_rolling_30d_repeat_rate`
OPTIONS(
  description="Q7: 30-day rolling repeat-purchase rate (>=2 orders) by customer segment",
  labels=[("owner", "analytics"), ("classification", "analytics")]
) AS
WITH dates AS (
  SELECT DISTINCT order_date AS as_of_date
  FROM `curated.fact_orders`
  WHERE order_date IS NOT NULL
),
cust_orders AS (
  SELECT
    D.as_of_date,
    COALESCE(C.segment, 'UNKNOWN') AS segment,
    O.customer_token,
    COUNT(DISTINCT O.order_id) AS orders_in_window
  FROM dates D
  INNER JOIN `curated.fact_orders` O
    ON O.order_date BETWEEN DATE_SUB(D.as_of_date, INTERVAL 29 DAY) AND D.as_of_date
   AND O.order_status != 'cancelled'
   AND O.customer_token IS NOT NULL
  LEFT JOIN `curated.dim_customer` C
    ON O.customer_token = C.customer_token AND C.is_current = TRUE
  GROUP BY D.as_of_date, segment, O.customer_token
)
SELECT
  as_of_date,
  segment,
  COUNT(*) AS active_customers_30d,
  COUNTIF(orders_in_window >= 2) AS repeat_customers_30d,
  ROUND(SAFE_DIVIDE(COUNTIF(orders_in_window >= 2), COUNT(*)), 4) AS repeat_purchase_rate
FROM cust_orders
GROUP BY as_of_date, segment;

-- Query 8: Marketing audience view (only currently consented customers, zero raw PII)
CREATE OR REPLACE VIEW `marts.mart_08_marketing_audience`
OPTIONS(
  description="Q8: Tokenized marketing audience containing only customers with marketing_consent = Y",
  labels=[("owner", "marketing"), ("classification", "restricted_internal")]
) AS
SELECT
  customer_token,
  region,
  segment,
  loyalty_tier,
  valid_from AS consent_effective_from,
  _spark_run_id
FROM `curated.dim_customer`
WHERE is_current = TRUE
  AND is_inferred = FALSE
  AND marketing_consent = 'Y';

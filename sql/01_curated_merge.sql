-- 1A. Fix up inferred customers when real snapshot arrives
UPDATE `curated.dim_customer` T
SET
  region = S.region,
  segment = S.segment,
  marketing_consent = S.marketing_consent,
  loyalty_tier = S.loyalty_tier,
  valid_from = TIMESTAMP('1970-01-01 00:00:00 UTC'),
  is_inferred = FALSE,
  _spark_run_id = S._spark_run_id
FROM `staging.customers_tokenized` S
WHERE T.customer_token = S.customer_token
  AND T.is_current = TRUE
  AND T.is_inferred = TRUE;

-- 1B. SCD Type 2 step 1: Close changed current rows (non-inferred)
UPDATE `curated.dim_customer` T
SET
  valid_to = S.updated_ts,
  is_current = FALSE
FROM `staging.customers_tokenized` S
WHERE T.customer_token = S.customer_token
  AND T.is_current = TRUE
  AND T.is_inferred = FALSE
  AND S.updated_ts > T.valid_from
  AND (
    T.region != S.region
    OR T.segment != S.segment
    OR T.marketing_consent != S.marketing_consent
    OR COALESCE(T.loyalty_tier, '') != COALESCE(S.loyalty_tier, '')
  );

-- 1C. SCD Type 2 step 2: Insert brand-new customers and new versions of changed customers
INSERT INTO `curated.dim_customer` (
  customer_token, region, segment, marketing_consent, loyalty_tier,
  valid_from, valid_to, is_current, is_inferred, _spark_run_id
)
SELECT
  S.customer_token,
  S.region,
  S.segment,
  S.marketing_consent,
  S.loyalty_tier,
  CASE
    WHEN EXISTS (SELECT 1 FROM `curated.dim_customer` E WHERE E.customer_token = S.customer_token)
      THEN S.updated_ts
    ELSE TIMESTAMP('1970-01-01 00:00:00 UTC')
  END AS valid_from,
  TIMESTAMP('9999-12-31 23:59:59 UTC') AS valid_to,
  TRUE AS is_current,
  FALSE AS is_inferred,
  S._spark_run_id
FROM `staging.customers_tokenized` S
WHERE NOT EXISTS (
  SELECT 1 FROM `curated.dim_customer` T
  WHERE T.customer_token = S.customer_token AND T.is_current = TRUE
);

-- 1D. Insert inferred customer members for orders whose customer hasn't appeared in snapshot yet
INSERT INTO `curated.dim_customer` (
  customer_token, region, segment, marketing_consent, loyalty_tier,
  valid_from, valid_to, is_current, is_inferred, _spark_run_id
)
SELECT DISTINCT
  O.customer_token,
  'UNKNOWN' AS region,
  'UNKNOWN' AS segment,
  'N' AS marketing_consent,
  CAST(NULL AS STRING) AS loyalty_tier,
  TIMESTAMP('1970-01-01 00:00:00 UTC') AS valid_from,
  TIMESTAMP('9999-12-31 23:59:59 UTC') AS valid_to,
  TRUE AS is_current,
  TRUE AS is_inferred,
  O._spark_run_id
FROM `staging.orders_enriched` O
WHERE O.customer_token IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM `curated.dim_customer` T WHERE T.customer_token = O.customer_token
  );

-- 2A. Fix up inferred products when catalog snapshot arrives
UPDATE `curated.dim_product` T
SET
  product_name = S.product_name,
  category = S.category,
  list_price = S.list_price,
  valid_from = TIMESTAMP('1970-01-01 00:00:00 UTC'),
  is_inferred = FALSE,
  _spark_run_id = S._spark_run_id
FROM `staging.products_clean` S
WHERE T.product_id = S.product_id
  AND T.is_current = TRUE
  AND T.is_inferred = TRUE;

-- 2B. SCD Type 2 close changed products
UPDATE `curated.dim_product` T
SET
  valid_to = S.updated_ts,
  is_current = FALSE
FROM `staging.products_clean` S
WHERE T.product_id = S.product_id
  AND T.is_current = TRUE
  AND T.is_inferred = FALSE
  AND S.updated_ts > T.valid_from
  AND (T.category != S.category OR T.list_price != S.list_price OR T.product_name != S.product_name);

-- 2C. Insert new / updated product versions
INSERT INTO `curated.dim_product` (
  product_id, product_name, category, list_price,
  valid_from, valid_to, is_current, is_inferred, _spark_run_id
)
SELECT
  S.product_id,
  S.product_name,
  S.category,
  S.list_price,
  CASE
    WHEN EXISTS (SELECT 1 FROM `curated.dim_product` E WHERE E.product_id = S.product_id)
      THEN S.updated_ts
    ELSE TIMESTAMP('1970-01-01 00:00:00 UTC')
  END AS valid_from,
  TIMESTAMP('9999-12-31 23:59:59 UTC') AS valid_to,
  TRUE AS is_current,
  FALSE AS is_inferred,
  S._spark_run_id
FROM `staging.products_clean` S
WHERE NOT EXISTS (
  SELECT 1 FROM `curated.dim_product` T
  WHERE T.product_id = S.product_id AND T.is_current = TRUE
);

-- 2D. Insert inferred product members for items sold before catalog snapshot arrives
INSERT INTO `curated.dim_product` (
  product_id, product_name, category, list_price,
  valid_from, valid_to, is_current, is_inferred, _spark_run_id
)
SELECT DISTINCT
  I.product_id,
  CONCAT('Inferred ', I.product_id) AS product_name,
  'UNKNOWN' AS category,
  0.0 AS list_price,
  TIMESTAMP('1970-01-01 00:00:00 UTC') AS valid_from,
  TIMESTAMP('9999-12-31 23:59:59 UTC') AS valid_to,
  TRUE AS is_current,
  TRUE AS is_inferred,
  I._spark_run_id
FROM `staging.order_items_enriched` I
WHERE NOT EXISTS (
  SELECT 1 FROM `curated.dim_product` T WHERE T.product_id = I.product_id
);

-- 3. Idempotent, out-of-order-safe MERGE into curated.fact_orders
MERGE `curated.fact_orders` T
USING `staging.orders_enriched` S
ON T.order_id = S.order_id
WHEN MATCHED AND COALESCE(S.updated_ts, S.items_updated_ts) >= COALESCE(T.updated_ts, T.items_updated_ts, TIMESTAMP('1970-01-01 00:00:00 UTC')) THEN
  UPDATE SET
    customer_token = COALESCE(S.customer_token, T.customer_token),
    order_status = COALESCE(S.order_status, T.order_status),
    order_total = COALESCE(S.order_total, T.order_total),
    currency = COALESCE(S.currency, T.currency),
    effective_rate_to_usd = COALESCE(S.effective_rate_to_usd, T.effective_rate_to_usd),
    order_total_usd = COALESCE(S.order_total_usd, T.order_total_usd),
    items_total = S.items_total,
    item_count = S.item_count,
    reconciliation_status = S.reconciliation_status,
    created_ts = COALESCE(S.created_ts, T.created_ts),
    updated_ts = COALESCE(S.updated_ts, T.updated_ts),
    items_updated_ts = S.items_updated_ts,
    order_date = COALESCE(S.order_date, T.order_date),
    _extract_run_id = COALESCE(S._extract_run_id, T._extract_run_id),
    _spark_run_id = S._spark_run_id
WHEN NOT MATCHED THEN
  INSERT (
    order_id, customer_token, order_status, order_total, currency,
    effective_rate_to_usd, order_total_usd, items_total, item_count,
    reconciliation_status, created_ts, updated_ts, items_updated_ts,
    order_date, _extract_run_id, _spark_run_id
  )
  VALUES (
    S.order_id, S.customer_token, S.order_status, S.order_total, S.currency,
    S.effective_rate_to_usd, S.order_total_usd, S.items_total, S.item_count,
    S.reconciliation_status, S.created_ts, S.updated_ts, S.items_updated_ts,
    S.order_date, S._extract_run_id, S._spark_run_id
  );

-- 4. Idempotent MERGE into curated.fact_order_items
MERGE `curated.fact_order_items` T
USING `staging.order_items_enriched` S
ON T.order_id = S.order_id AND T.item_id = S.item_id
WHEN MATCHED AND S.updated_ts >= T.updated_ts THEN
  UPDATE SET
    product_id = S.product_id,
    customer_token = COALESCE(S.customer_token, T.customer_token),
    quantity = S.quantity,
    unit_price = S.unit_price,
    line_total = S.line_total,
    line_total_usd = S.line_total_usd,
    currency = S.currency,
    category = S.category,
    order_date = S.order_date,
    updated_ts = S.updated_ts,
    _spark_run_id = S._spark_run_id
WHEN NOT MATCHED THEN
  INSERT (
    order_id, item_id, product_id, customer_token, quantity, unit_price,
    line_total, line_total_usd, currency, category, order_date, updated_ts, _spark_run_id
  )
  VALUES (
    S.order_id, S.item_id, S.product_id, S.customer_token, S.quantity, S.unit_price,
    S.line_total, S.line_total_usd, S.currency, S.category, S.order_date, S.updated_ts, S._spark_run_id
  );

-- 5. Idempotent MERGE into restricted pii_vault.customer_pii
MERGE `pii_vault.customer_pii` T
USING `staging.pii_vault_staging` S
ON T.customer_token = S.customer_token
WHEN MATCHED AND S.updated_ts >= T.updated_ts THEN
  UPDATE SET
    customer_id = S.customer_id,
    name = S.name,
    email = S.email,
    phone = S.phone,
    address = S.address,
    updated_ts = S.updated_ts,
    _spark_run_id = S._spark_run_id
WHEN NOT MATCHED THEN
  INSERT (customer_token, customer_id, name, email, phone, address, updated_ts, _spark_run_id)
  VALUES (S.customer_token, S.customer_id, S.name, S.email, S.phone, S.address, S.updated_ts, S._spark_run_id);

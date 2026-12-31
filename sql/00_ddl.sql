-- Curated: SCD Type 2 Customer Dimension (tokenized only, inferred members supported)
CREATE TABLE IF NOT EXISTS `curated.dim_customer` (
  customer_token STRING NOT NULL OPTIONS(description="Keyed HMAC-SHA256 customer token"),
  region STRING NOT NULL OPTIONS(description="Customer region (US, EU, UK, IN, UNKNOWN)"),
  segment STRING NOT NULL OPTIONS(description="Customer segment (retail, smb, enterprise, UNKNOWN)"),
  marketing_consent STRING NOT NULL OPTIONS(description="Marketing consent flag (Y/N)"),
  loyalty_tier STRING OPTIONS(description="Optional additive schema-drift column"),
  valid_from TIMESTAMP NOT NULL OPTIONS(description="SCD2 inclusive effective start timestamp"),
  valid_to TIMESTAMP NOT NULL OPTIONS(description="SCD2 exclusive effective end timestamp"),
  is_current BOOL NOT NULL OPTIONS(description="True for active SCD2 record"),
  is_inferred BOOL NOT NULL OPTIONS(description="True when created before customer snapshot arrived"),
  _spark_run_id STRING NOT NULL OPTIONS(description="Lineage run ID")
)
CLUSTER BY customer_token, is_current
OPTIONS(
  description="SCD Type 2 customer dimension without raw PII (grain: customer_token + valid_from)",
  labels=[("owner", "data_engineering"), ("classification", "internal")]
);

-- Curated: SCD Type 2 Product Dimension
CREATE TABLE IF NOT EXISTS `curated.dim_product` (
  product_id STRING NOT NULL OPTIONS(description="Product identifier"),
  product_name STRING NOT NULL OPTIONS(description="Product display name"),
  category STRING NOT NULL OPTIONS(description="Product category"),
  list_price FLOAT64 NOT NULL OPTIONS(description="Catalog list price"),
  valid_from TIMESTAMP NOT NULL OPTIONS(description="SCD2 inclusive effective start"),
  valid_to TIMESTAMP NOT NULL OPTIONS(description="SCD2 exclusive effective end"),
  is_current BOOL NOT NULL OPTIONS(description="True for active SCD2 record"),
  is_inferred BOOL NOT NULL OPTIONS(description="True when sold before catalog snapshot arrived"),
  _spark_run_id STRING NOT NULL OPTIONS(description="Lineage run ID")
)
CLUSTER BY product_id, is_current
OPTIONS(
  description="SCD Type 2 product dimension with inferred-member support (grain: product_id + valid_from)",
  labels=[("owner", "catalog_team"), ("classification", "internal")]
);

-- Curated: Reconciled Fact Orders (partitioned by order_date, clustered by customer_token, order_id)
CREATE TABLE IF NOT EXISTS `curated.fact_orders` (
  order_id STRING NOT NULL OPTIONS(description="Unique order identifier"),
  customer_token STRING OPTIONS(description="Keyed HMAC-SHA256 customer token"),
  order_status STRING OPTIONS(description="placed, completed, cancelled, refunded"),
  order_total FLOAT64 OPTIONS(description="Order total in original currency"),
  currency STRING OPTIONS(description="Original 3-letter currency"),
  effective_rate_to_usd FLOAT64 OPTIONS(description="FX conversion rate to USD"),
  order_total_usd FLOAT64 OPTIONS(description="Order total converted to USD"),
  items_total FLOAT64 OPTIONS(description="Sum of item line_total in original currency"),
  item_count INT64 OPTIONS(description="Count of order items"),
  reconciliation_status STRING OPTIONS(description="matched, mismatch, items_pending, order_pending"),
  created_ts TIMESTAMP OPTIONS(description="Order creation UTC timestamp"),
  updated_ts TIMESTAMP OPTIONS(description="Latest order update UTC timestamp"),
  items_updated_ts TIMESTAMP OPTIONS(description="Latest item update UTC timestamp"),
  order_date DATE OPTIONS(description="Partition date derived from created_ts or items_updated_ts"),
  _extract_run_id STRING OPTIONS(description="Extractor lineage run ID"),
  _spark_run_id STRING OPTIONS(description="Spark lineage run ID")
)
PARTITION BY order_date
CLUSTER BY customer_token, order_id
OPTIONS(
  description="Reconciled order grain fact table loaded via idempotent MERGE",
  labels=[("owner", "data_engineering"), ("classification", "internal")]
);

-- Curated: Order Items Fact
CREATE TABLE IF NOT EXISTS `curated.fact_order_items` (
  order_id STRING NOT NULL OPTIONS(description="Order identifier"),
  item_id STRING NOT NULL OPTIONS(description="Item identifier"),
  product_id STRING NOT NULL OPTIONS(description="Product identifier"),
  customer_token STRING OPTIONS(description="Tokenized customer key"),
  quantity INT64 OPTIONS(description="Item quantity"),
  unit_price FLOAT64 OPTIONS(description="Item unit price"),
  line_total FLOAT64 OPTIONS(description="quantity * unit_price"),
  line_total_usd FLOAT64 OPTIONS(description="line_total converted to USD"),
  currency STRING OPTIONS(description="Order currency"),
  category STRING OPTIONS(description="Product category"),
  order_date DATE OPTIONS(description="Partition date"),
  updated_ts TIMESTAMP OPTIONS(description="Item update UTC timestamp"),
  _spark_run_id STRING OPTIONS(description="Spark lineage run ID")
)
PARTITION BY order_date
CLUSTER BY product_id, order_id
OPTIONS(
  description="Order line-item fact table loaded via idempotent MERGE (grain: order_id + item_id)",
  labels=[("owner", "data_engineering"), ("classification", "internal")]
);

-- Ops Tables
CREATE TABLE IF NOT EXISTS `ops.dq_results` (
  run_id STRING NOT NULL,
  target_date DATE NOT NULL,
  check_name STRING NOT NULL,
  status STRING NOT NULL,
  failed_count INT64 NOT NULL,
  details STRING,
  checked_at TIMESTAMP NOT NULL
)
PARTITION BY target_date
OPTIONS(description="BigQuery Data Quality gate execution log", labels=[("owner", "data_engineering"), ("classification", "ops")]);

CREATE TABLE IF NOT EXISTS `ops.dataset_status` (
  dataset_name STRING NOT NULL,
  partition_date DATE NOT NULL,
  status STRING NOT NULL,
  last_refresh_ts TIMESTAMP NOT NULL,
  row_count INT64 NOT NULL,
  dq_status STRING NOT NULL,
  run_id STRING NOT NULL
)
PARTITION BY partition_date
OPTIONS(description="Dataset partition status (PROVISIONAL vs FINAL) backing status-api", labels=[("owner", "data_engineering"), ("classification", "ops")]);

CREATE TABLE IF NOT EXISTS `ops.pii_audit_log` (
  audit_id STRING NOT NULL,
  caller_identity STRING NOT NULL,
  customer_id STRING NOT NULL,
  accessed_at TIMESTAMP NOT NULL,
  found BOOL NOT NULL
)
OPTIONS(description="Immutable audit trail for pii-lookup calls", labels=[("owner", "security"), ("classification", "audit")]);

CREATE TABLE IF NOT EXISTS `ops.deletion_evidence` (
  deletion_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  customer_token STRING NOT NULL,
  deleted_layers STRING NOT NULL,
  temporary_retention_note STRING NOT NULL,
  executed_at TIMESTAMP NOT NULL
)
OPTIONS(description="72-hour GDPR/privacy deletion audit evidence", labels=[("owner", "privacy_legal"), ("classification", "audit")]);

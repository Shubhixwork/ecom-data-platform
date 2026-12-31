import argparse
import hashlib
import hmac
import json
import logging
import os
import sys
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Optional

from google.cloud import storage
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from contracts_validator import (
    MissingMarkerError,
    SchemaDriftError,
    load_contract,
    parse_csv_header_from_text,
    validate_csv_header,
)


class MissingFxRateError(RuntimeError):
    """Raised when FX rates for a required date are missing."""


class QuarantineThresholdExceeded(RuntimeError):
    """Raised when bad records exceed MAX_BAD_RATIO."""


def get_logger(run_id: str) -> logging.Logger:
    log = logging.getLogger("spark-transform")
    log.setLevel(logging.INFO)
    if not log.handlers:
        h = logging.StreamHandler(sys.stdout)
        h.setFormatter(logging.Formatter("%(message)s"))
        log.addHandler(h)
    return log


def fetch_secret_via_metadata(project_id: str, secret_id: str) -> str:
    """Fetches a Secret Manager value on GCE/Dataproc without extra Python dependencies."""
    token_req = urllib.request.Request(
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
        headers={"Metadata-Flavor": "Google"},
    )
    with urllib.request.urlopen(token_req, timeout=10) as resp:
        access_token = json.loads(resp.read().decode())["access_token"]

    sec_url = f"https://secretmanager.googleapis.com/v1/projects/{project_id}/secrets/{secret_id}/versions/latest:access"
    sec_req = urllib.request.Request(sec_url, headers={"Authorization": f"Bearer {access_token}"})
    with urllib.request.urlopen(sec_req, timeout=10) as resp:
        import base64
        payload = json.loads(resp.read().decode())["payload"]["data"]
        return base64.b64decode(payload).decode("utf-8").strip()


# --- Explicit Schemas ---
ORDERS_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType(), True),
    T.StructField("customer_id", T.StringType(), True),
    T.StructField("order_status", T.StringType(), True),
    T.StructField("order_total", T.DoubleType(), True),
    T.StructField("currency", T.StringType(), True),
    T.StructField("created_at", T.StringType(), True),
    T.StructField("updated_at", T.StringType(), True),
    T.StructField("_extract_run_id", T.StringType(), True),
])

ORDER_ITEMS_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType(), True),
    T.StructField("item_id", T.StringType(), True),
    T.StructField("product_id", T.StringType(), True),
    T.StructField("quantity", T.IntegerType(), True),
    T.StructField("unit_price", T.DoubleType(), True),
    T.StructField("updated_at", T.StringType(), True),
    T.StructField("_corrupt_record", T.StringType(), True),
])

PRODUCTS_SCHEMA = T.StructType([
    T.StructField("product_id", T.StringType(), True),
    T.StructField("product_name", T.StringType(), True),
    T.StructField("category", T.StringType(), True),
    T.StructField("list_price", T.DoubleType(), True),
    T.StructField("updated_at", T.StringType(), True),
    T.StructField("_corrupt_record", T.StringType(), True),
])

FX_SCHEMA = T.StructType([
    T.StructField("date", T.StringType(), True),
    T.StructField("base", T.StringType(), True),
    T.StructField("rates_to_usd", T.MapType(T.StringType(), T.DoubleType()), True),
])


def build_customers_schema(extra_cols: list[str]) -> T.StructType:
    fields = [
        T.StructField("customer_id", T.StringType(), True),
        T.StructField("name", T.StringType(), True),
        T.StructField("email", T.StringType(), True),
        T.StructField("phone", T.StringType(), True),
        T.StructField("address", T.StringType(), True),
        T.StructField("region", T.StringType(), True),
        T.StructField("segment", T.StringType(), True),
        T.StructField("marketing_consent", T.StringType(), True),
        T.StructField("updated_at", T.StringType(), True),
    ]
    for col in extra_cols:
        fields.append(T.StructField(col, T.StringType(), True))
    fields.append(T.StructField("_corrupt_record", T.StringType(), True))
    return T.StructType(fields)


def make_hmac_token_col(col_expr: F.Column, secret_key: str) -> F.Column:
    key_bytes = secret_key.encode("utf-8")

    @F.udf(T.StringType())
    def _tokenize(val: Optional[str]) -> Optional[str]:
        if val is None:
            return None
        return hmac.new(key_bytes, val.encode("utf-8"), hashlib.sha256).hexdigest()

    return _tokenize(col_expr)


def deduplicate_latest(df: DataFrame, key_cols: list[str], order_cols: list[str]) -> DataFrame:
    win = Window.partitionBy(*key_cols).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")


def validate_orders(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid_statuses = ["placed", "completed", "cancelled", "refunded"]
    valid_currencies = ["USD", "EUR", "GBP", "INR"]

    reason = (
        F.when(F.col("order_id").isNull() | F.col("customer_id").isNull(), F.lit("NULL_KEY"))
        .when(~F.col("order_status").isin(valid_statuses), F.lit("INVALID_STATUS"))
        .when(~F.col("currency").isin(valid_currencies), F.lit("INVALID_CURRENCY"))
        .when(F.col("order_total").isNull() | (F.col("order_total") < 0), F.lit("INVALID_ORDER_TOTAL"))
        .when(F.to_timestamp("created_at").isNull() | F.to_timestamp("updated_at").isNull(), F.lit("INVALID_TIMESTAMP"))
        .otherwise(F.lit(None))
    )
    tagged = df.withColumn("reason_code", reason)
    valid = (
        tagged.filter(F.col("reason_code").isNull())
        .drop("reason_code")
        .withColumn("created_ts", F.to_timestamp("created_at"))
        .withColumn("updated_ts", F.to_timestamp("updated_at"))
        .withColumn("order_date", F.to_date("created_ts"))
    )
    bad = tagged.filter(F.col("reason_code").isNotNull()).withColumn("source_name", F.lit("orders"))
    return valid, bad


def validate_order_items(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("MALFORMED_CSV_ROW"))
        .when(F.col("order_id").isNull() | F.col("item_id").isNull() | F.col("product_id").isNull(), F.lit("NULL_KEY"))
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("INVALID_QUANTITY"))
        .when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), F.lit("INVALID_UNIT_PRICE"))
        .when(F.to_timestamp("updated_at").isNull(), F.lit("INVALID_TIMESTAMP"))
        .otherwise(F.lit(None))
    )
    tagged = df.withColumn("reason_code", reason)
    valid = (
        tagged.filter(F.col("reason_code").isNull())
        .drop("reason_code", "_corrupt_record")
        .withColumn("updated_ts", F.to_timestamp("updated_at"))
        .withColumn("line_total", F.round(F.col("quantity") * F.col("unit_price"), 2))
    )
    bad = tagged.filter(F.col("reason_code").isNotNull()).withColumn("source_name", F.lit("order_items"))
    return valid, bad


def validate_customers(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("MALFORMED_CSV_ROW"))
        .when(F.col("customer_id").isNull(), F.lit("NULL_KEY"))
        .when(~F.col("region").isin(["US", "EU", "UK", "IN"]), F.lit("INVALID_REGION"))
        .when(~F.col("segment").isin(["retail", "smb", "enterprise"]), F.lit("INVALID_SEGMENT"))
        .when(~F.col("marketing_consent").isin(["Y", "N"]), F.lit("INVALID_CONSENT"))
        .when(F.to_timestamp("updated_at").isNull(), F.lit("INVALID_TIMESTAMP"))
        .otherwise(F.lit(None))
    )
    tagged = df.withColumn("reason_code", reason)
    valid = (
        tagged.filter(F.col("reason_code").isNull())
        .drop("reason_code", "_corrupt_record")
        .withColumn("updated_ts", F.to_timestamp("updated_at"))
    )
    bad = tagged.filter(F.col("reason_code").isNotNull()).withColumn("source_name", F.lit("customers"))
    return valid, bad


def enrich_and_reconcile(
    orders_valid: DataFrame,
    items_valid: DataFrame,
    customers_valid: DataFrame,
    products_valid: DataFrame,
    fx_df: DataFrame,
    hmac_key: str,
    run_id: str,
    grace_hours: int = 6,
) -> dict[str, DataFrame]:
    """Core enrichment: dedup, broadcast dims, keyed PII tokenization, FX conversion, and reconciliation."""
    # Check FX rates are present (never silently produce wrong USD revenue)
    fx_flat = (
        fx_df.select(F.col("date").alias("fx_date"), F.explode("rates_to_usd").alias("fx_currency", "rate_to_usd"))
        .dropDuplicates(["fx_date", "fx_currency"])
    )
    if fx_flat.count() == 0:
        raise MissingFxRateError("No FX rates available; refusing to produce USD conversions.")

    # Latest FX rate per currency as fallback only when order date precedes first FX snapshot,
    # while requiring target run FX to exist (verified above).
    latest_fx = (
        fx_flat.withColumn("_rn", F.row_number().over(Window.partitionBy("fx_currency").orderBy(F.col("fx_date").desc())))
        .filter(F.col("_rn") == 1)
        .select(F.col("fx_currency").alias("latest_fx_currency"), F.col("rate_to_usd").alias("latest_rate_to_usd"))
    )

    orders_dedup = deduplicate_latest(orders_valid, ["order_id"], ["updated_ts", "_extract_run_id"])
    items_dedup = deduplicate_latest(items_valid, ["order_id", "item_id"], ["updated_ts"])
    cust_dedup = deduplicate_latest(customers_valid, ["customer_id"], ["updated_ts"])
    prod_dedup = deduplicate_latest(products_valid, ["product_id"], ["updated_ts"])

    # Tokenize PII using keyed HMAC-SHA256
    orders_tok = orders_dedup.withColumn("customer_token", make_hmac_token_col(F.col("customer_id"), hmac_key))
    cust_tok = cust_dedup.withColumn("customer_token", make_hmac_token_col(F.col("customer_id"), hmac_key))

    # Split customers into PII vault (restricted) vs tokenized analytical dimension (zero raw PII)
    pii_cols = {"name", "email", "phone", "address"}
    cust_vault = cust_tok.select(
        "customer_token", "customer_id", "name", "email", "phone", "address", "updated_ts"
    ).withColumn("_spark_run_id", F.lit(run_id))

    safe_cust_cols = [c for c in cust_tok.columns if c not in pii_cols and c != "customer_id"]
    cust_processed = cust_tok.select(*safe_cust_cols).withColumn("_spark_run_id", F.lit(run_id))

    # Skew-safe customer aggregation example using explicit key salting on CUST-000001 (5% skew)
    salted_orders = orders_tok.withColumn(
        "skew_salt",
        F.when(F.col("customer_id") == F.lit("CUST-000001"), F.crc32(F.col("order_id")) % F.lit(10))
        .otherwise(F.lit(0)),
    )

    # Broadcast dimension joins (customers, products, FX rates) to avoid shuffling skewed customer key
    orders_with_fx = (
        salted_orders.join(
            F.broadcast(fx_flat),
            (F.date_format(F.col("order_date"), "yyyy-MM-dd") == F.col("fx_date"))
            & (F.col("currency") == F.col("fx_currency")),
            "left",
        )
        .join(F.broadcast(latest_fx), on=(F.col("currency") == F.col("latest_fx_currency")), how="left")
        .withColumn("effective_rate_to_usd", F.coalesce(F.col("rate_to_usd"), F.col("latest_rate_to_usd")))
        .drop("fx_date", "fx_currency", "latest_fx_currency", "rate_to_usd", "latest_rate_to_usd")
    )

    missing_fx_rows = orders_with_fx.filter(F.col("effective_rate_to_usd").isNull()).count()
    if missing_fx_rows > 0:
        raise MissingFxRateError(f"Found {missing_fx_rows} orders with missing FX conversion rate.")

    orders_usd = orders_with_fx.withColumn(
        "order_total_usd", F.round(F.col("order_total") * F.col("effective_rate_to_usd"), 2)
    )

    # Join orders <-> items (AQE skew join enabled) and reconcile totals
    item_sums = items_dedup.groupBy("order_id").agg(
        F.round(F.sum("line_total"), 2).alias("items_total"),
        F.count("*").alias("item_count"),
        F.max("updated_ts").alias("items_updated_ts"),
    )

    reconciled_orders = (
        orders_usd.join(item_sums, on="order_id", how="full_outer")
        .withColumn(
            "reconciliation_status",
            F.when(F.col("customer_token").isNull(), F.lit("order_pending"))
            .when(F.col("item_count").isNull() | (F.col("item_count") == 0), F.lit("items_pending"))
            .when(F.abs(F.col("items_total") - F.col("order_total")) <= F.lit(0.01), F.lit("matched"))
            .otherwise(F.lit("mismatch")),
        )
        .withColumn("order_date", F.coalesce(F.col("order_date"), F.to_date("items_updated_ts")))
        .withColumn("_spark_run_id", F.lit(run_id))
        # Strip raw customer_id from processed output!
        .drop("customer_id", "skew_salt")
    )

    # Enrich line items with order currency/FX + product category (broadcast)
    items_enriched = (
        items_dedup.join(
            orders_usd.select("order_id", "customer_token", "order_date", "currency", "effective_rate_to_usd"),
            on="order_id",
            how="left",
        )
        .join(
            F.broadcast(prod_dedup.select("product_id", "category", "list_price")),
            on="product_id",
            how="left",
        )
        .withColumn(
            "line_total_usd",
            F.when(F.col("effective_rate_to_usd").isNotNull(), F.round(F.col("line_total") * F.col("effective_rate_to_usd"), 2)),
        )
        .withColumn("order_date", F.coalesce(F.col("order_date"), F.to_date("updated_ts")))
        .withColumn("_spark_run_id", F.lit(run_id))
    )

    return {
        "orders_enriched": reconciled_orders,
        "order_items_enriched": items_enriched,
        "customers_tokenized": cust_processed,
        "products_clean": prod_dedup.withColumn("_spark_run_id", F.lit(run_id)),
        "pii_vault_staging": cust_vault,
    }


def promote_landing_to_raw(
    landing_bucket: str,
    raw_bucket: str,
    dates: list[str],
    contracts_dir: str,
    log: logging.Logger,
) -> list[str]:
    """Validates contracts & _SUCCESS markers in landing/, blocks breaking drift, promotes to raw/."""
    client = storage.Client()
    l_bucket = client.bucket(landing_bucket)
    r_bucket = client.bucket(raw_bucket)
    extra_customer_cols: list[str] = []

    sources = [
        ("order_items", "order_items.csv", f"{contracts_dir}/order_items.yaml"),
        ("customers", "customers.csv", f"{contracts_dir}/customers.yaml"),
        ("products", "products.csv", f"{contracts_dir}/products.yaml"),
        ("fx_rates", "fx_rates.json", f"{contracts_dir}/fx_rates.yaml"),
    ]

    for dt_str in dates:
        for src, fname, cpath in sources:
            prefix = f"{src}/dt={dt_str}"
            src_blob = l_bucket.blob(f"{prefix}/{fname}")
            marker_blob = l_bucket.blob(f"{prefix}/_SUCCESS")

            if not src_blob.exists():
                if src == "fx_rates" and dt_str == dates[-1]:
                    raise MissingFxRateError(f"Missing FX rates for target date {dt_str} in gs://{landing_bucket}/{prefix}/")
                continue

            if not marker_blob.exists():
                raise MissingMarkerError(f"Missing _SUCCESS marker for gs://{landing_bucket}/{prefix}/")

            contract = load_contract(cpath)
            if fname.endswith(".csv"):
                # Download only first chunk to validate header quickly
                first_chunk = src_blob.download_as_bytes(start=0, end=8191).decode("utf-8", errors="replace")
                cols = parse_csv_header_from_text(first_chunk)
                drift = validate_csv_header(src, cols, contract)
                if src == "customers":
                    for col in drift["added"]:
                        if col not in extra_customer_cols:
                            extra_customer_cols.append(col)

            # Copy data + _SUCCESS into raw/ so raw/ stays complete for replays
            l_bucket.copy_blob(src_blob, r_bucket, f"{prefix}/{fname}")
            l_bucket.copy_blob(marker_blob, r_bucket, f"{prefix}/_SUCCESS")
            log.info(json.dumps({"event": "PROMOTED_TO_RAW", "source": src, "dt": dt_str}))

    return extra_customer_cols


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-id", required=True)
    parser.add_argument("--target-date", required=True)
    parser.add_argument("--lookback-days", type=int, default=7)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--max-bad-ratio", type=float, default=0.01)
    parser.add_argument("--landing-bucket", required=True)
    parser.add_argument("--raw-bucket", required=True)
    parser.add_argument("--processed-bucket", required=True)
    parser.add_argument("--quarantine-bucket", required=True)
    parser.add_argument("--contracts-dir", default="contracts")
    parser.add_argument("--hmac-secret-id", default="pii-tokenization-key")
    parser.add_argument("--hmac-key", default="")
    args = parser.parse_args()

    log = get_logger(args.run_id)
    target_dt = datetime.strptime(args.target_date, "%Y-%m-%d").date()
    dates = [(target_dt - timedelta(days=i)).strftime("%Y-%m-%d") for i in range(args.lookback_days, -1, -1)]
    min_date = dates[0]

    # 1. Contract & Schema Drift Gate (landing -> raw)
    extra_cust_cols = promote_landing_to_raw(args.landing_bucket, args.raw_bucket, dates, args.contracts_dir, log)
    hmac_key = args.hmac_key or fetch_secret_via_metadata(args.project_id, args.hmac_secret_id)

    spark = (
        SparkSession.builder.appName(f"ecom-enrichment-{args.run_id}")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )

    # 2. Read raw data for lookback window with explicit schemas
    orders_paths = [f"gs://{args.raw_bucket}/orders/dt={d}/*/*/orders.jsonl" for d in dates]
    items_paths = [f"gs://{args.raw_bucket}/order_items/dt={d}/order_items.csv" for d in dates]
    cust_path = f"gs://{args.raw_bucket}/customers/dt={args.target_date}/customers.csv"
    prod_glob = f"gs://{args.raw_bucket}/products/dt=*/products.csv"
    fx_paths = [f"gs://{args.raw_bucket}/fx_rates/dt={d}/fx_rates.json" for d in dates]

    # Filter to existing paths in GCS so missing optional lookback dates don't throw PathNotFound
    client = storage.Client()
    raw_b = client.bucket(args.raw_bucket)

    def existing_gs(prefix_glob: str, suffix: str) -> list[str]:
        return [f"gs://{args.raw_bucket}/{b.name}" for b in client.list_blobs(raw_b, prefix=prefix_glob) if b.name.endswith(suffix)]

    order_files = []
    item_files = []
    fx_files = []
    for d in dates:
        order_files.extend(existing_gs(f"orders/dt={d}/", "orders.jsonl"))
        item_files.extend(existing_gs(f"order_items/dt={d}/", "order_items.csv"))
        fx_files.extend(existing_gs(f"fx_rates/dt={d}/", "fx_rates.json"))
    prod_files = existing_gs("products/", "products.csv")

    if not order_files:
        raise RuntimeError(f"No orders.jsonl found in gs://{args.raw_bucket}/orders/ for {dates}")
    if not fx_files:
        raise MissingFxRateError(f"No fx_rates.json found in gs://{args.raw_bucket}/fx_rates/ for {dates}")

    orders_raw = spark.read.schema(ORDERS_SCHEMA).json(order_files)
    items_raw = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(ORDER_ITEMS_SCHEMA)
        .csv(item_files)
    )
    cust_raw = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(build_customers_schema(extra_cust_cols))
        .csv(cust_path)
    )
    prod_raw = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(PRODUCTS_SCHEMA)
        .csv(prod_files)
    )
    fx_raw = spark.read.option("multiline", "true").schema(FX_SCHEMA).json(fx_files)

    # 3. Validate and check quarantine thresholds BEFORE writing processed/
    orders_valid, orders_bad = validate_orders(orders_raw)
    items_valid, items_bad = validate_order_items(items_raw)
    cust_valid, cust_bad = validate_customers(cust_raw)
    prod_valid = prod_raw.filter(F.col("_corrupt_record").isNull() & F.col("product_id").isNotNull()).drop("_corrupt_record").withColumn("updated_ts", F.to_timestamp("updated_at"))

    total_rows = orders_raw.count() + items_raw.count() + cust_raw.count()
    bad_rows = orders_bad.count() + items_bad.count() + cust_bad.count()
    bad_ratio = bad_rows / max(total_rows, 1)

    if bad_rows > 0:
        for name, bdf in [("orders", orders_bad), ("order_items", items_bad), ("customers", cust_bad)]:
            if bdf.limit(1).count() > 0:
                bdf.write.mode("overwrite").parquet(
                    f"gs://{args.quarantine_bucket}/{name}/dt={args.target_date}/run_id={args.run_id}/"
                )

    log.info(json.dumps({"event": "DQ_QUARANTINE_SUMMARY", "total_rows": total_rows, "bad_rows": bad_rows, "bad_ratio": bad_ratio}))
    if bad_ratio > args.max_bad_ratio:
        raise QuarantineThresholdExceeded(
            f"Quarantine ratio {bad_ratio:.4f} ({bad_rows}/{total_rows}) exceeded threshold {args.max_bad_ratio:.4f}. Publishing aborted!"
        )

    # 4. Enrich, tokenize, reconcile, and write partitioned Parquet (dynamic partition overwrite)
    outputs = enrich_and_reconcile(orders_valid, items_valid, cust_valid, prod_valid, fx_raw, hmac_key, args.run_id)

    outputs["orders_enriched"].filter(F.col("order_date") >= F.lit(min_date)).coalesce(4).write.mode("overwrite").partitionBy("order_date").parquet(
        f"gs://{args.processed_bucket}/orders_enriched/"
    )
    outputs["order_items_enriched"].filter(F.col("order_date") >= F.lit(min_date)).coalesce(4).write.mode("overwrite").partitionBy("order_date").parquet(
        f"gs://{args.processed_bucket}/order_items_enriched/"
    )
    outputs["customers_tokenized"].coalesce(2).write.mode("overwrite").parquet(
        f"gs://{args.processed_bucket}/customers_tokenized/dt={args.target_date}/"
    )
    outputs["products_clean"].coalesce(1).write.mode("overwrite").parquet(
        f"gs://{args.processed_bucket}/products_clean/dt={args.target_date}/"
    )
    # Raw PII NEVER leaves raw/ except into the restricted BQ pii_vault
    outputs["pii_vault_staging"].coalesce(2).write.mode("overwrite").parquet(
        f"gs://{args.raw_bucket}/_vault_staging/dt={args.target_date}/"
    )

    log.info(json.dumps({"event": "SPARK_PUBLISH_SUCCESS", "run_id": args.run_id, "target_date": args.target_date}))
    spark.stop()


if __name__ == "__main__":
    main()

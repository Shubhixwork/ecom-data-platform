import sys
from pathlib import Path
import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "spark"))
import contracts_validator
import transform


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("unit-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_dedup_and_reconciliation_classifications(spark):
    orders_df = spark.createDataFrame(
        [
            ("ORD-1", "CUST-1", "completed", 100.0, "USD", "2026-12-01T10:00:00Z", "2026-12-01T10:00:00Z", "r1"),
            ("ORD-1", "CUST-1", "refunded", 100.0, "USD", "2026-12-01T10:00:00Z", "2026-12-01T12:00:00Z", "r2"),
            ("ORD-2", "CUST-2", "completed", 200.0, "USD", "2026-12-01T10:00:00Z", "2026-12-01T10:00:00Z", "r1"),
            ("ORD-3", "CUST-3", "placed", 50.0, "USD", "2026-12-01T10:00:00Z", "2026-12-01T10:00:00Z", "r1"),
        ],
        schema=transform.ORDERS_SCHEMA,
    )
    items_df = spark.createDataFrame(
        [
            ("ORD-1", "I-1", "P1", 2, 50.0, "2026-12-01 10:05:00", None),   # matched (100 == 100)
            ("ORD-2", "I-2", "P1", 1, 150.0, "2026-12-01 10:05:00", None),  # mismatch (150 != 200)
            ("ORD-4", "I-4", "P1", 1, 75.0, "2026-12-01 10:05:00", None),   # order_pending
        ],
        schema=transform.ORDER_ITEMS_SCHEMA,
    )
    cust_df = spark.createDataFrame(
        [("CUST-1", "Alice", "a@ex.com", "555", "1 St", "US", "retail", "Y", "2026-12-01 09:00:00", None)],
        schema=transform.build_customers_schema([]),
    )
    prod_df = spark.createDataFrame(
        [("P1", "Lamp", "Home", 50.0, "2026-12-01 00:00:00", None)],
        schema=transform.PRODUCTS_SCHEMA,
    )
    fx_df = spark.createDataFrame(
        [("2026-12-01", "USD", {"USD": 1.0, "EUR": 1.08, "GBP": 1.26, "INR": 0.012})],
        schema=transform.FX_SCHEMA,
    )

    o_valid, _ = transform.validate_orders(orders_df)
    i_valid, _ = transform.validate_order_items(items_df)
    c_valid, _ = transform.validate_customers(cust_df)
    p_valid = prod_df.drop("_corrupt_record").withColumn("updated_ts", transform.F.to_timestamp("updated_at"))

    res = transform.enrich_and_reconcile(o_valid, i_valid, c_valid, p_valid, fx_df, "secret-key-123", "run-test")

    rec = {r["order_id"]: r for r in res["orders_enriched"].collect()}
    assert rec["ORD-1"]["order_status"] == "refunded"  # Dedup kept latest updated_at
    assert rec["ORD-1"]["reconciliation_status"] == "matched"
    assert rec["ORD-2"]["reconciliation_status"] == "mismatch"
    assert rec["ORD-3"]["reconciliation_status"] == "items_pending"
    assert rec["ORD-4"]["reconciliation_status"] == "order_pending"

    # Raw PII & raw customer_id must NOT exist in processed outputs
    assert "customer_id" not in res["orders_enriched"].columns
    assert "email" not in res["customers_tokenized"].columns
    assert "customer_token" in res["customers_tokenized"].columns


def test_quarantine_bad_rows_and_schema_drift(spark):
    items_df = spark.createDataFrame(
        [
            ("ORD-1", "I-1", "P1", 1, 10.0, "2026-12-01 10:00:00", None),
            ("ORD-2", "I-2", "P1", -5, 10.0, "2026-12-01 10:00:00", None),  # negative qty
            ("ORD-3", "I-3", "P1", None, None, None, "bad,csv,row"),        # corrupt csv
        ],
        schema=transform.ORDER_ITEMS_SCHEMA,
    )
    valid, bad = transform.validate_order_items(items_df)
    assert valid.count() == 1
    assert bad.count() == 2

    cust_contract = contracts_validator.load_contract("contracts/customers.yaml")
    additive = contracts_validator.validate_csv_header(
        "customers",
        ["customer_id", "name", "email", "phone", "address", "region", "segment", "marketing_consent", "updated_at", "loyalty_tier"],
        cust_contract,
    )
    assert additive["added"] == ["loyalty_tier"]

    items_contract = contracts_validator.load_contract("contracts/order_items.yaml")
    with pytest.raises(contracts_validator.SchemaDriftError, match="order_items.*unit_price"):
        contracts_validator.validate_csv_header(
            "order_items",
            ["order_id", "item_id", "product_id", "quantity", "price", "updated_at"],
            items_contract,
        )

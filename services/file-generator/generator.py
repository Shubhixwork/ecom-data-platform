import csv
import hashlib
import io
import json
import logging
import os
import random
import sys
from datetime import datetime, timedelta, timezone

import httpx
from faker import Faker
from google.cloud import storage

class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({
            "severity": record.levelname,
            "service": "file-generator",
            "message": record.getMessage(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })

handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(JsonFormatter())
logger = logging.getLogger("file-generator")
logger.setLevel(logging.INFO)
logger.handlers = [handler]

LANDING_BUCKET = os.environ["LANDING_BUCKET"]
ORDERS_API_URL = os.environ.get("ORDERS_API_URL", "").rstrip("/")
API_TOKEN = os.environ.get("API_TOKEN", "").strip()
TARGET_DATE = os.environ.get("TARGET_DATE") or (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
CORRECTION_DAYS = [int(x) for x in os.environ.get("CORRECTION_DAYS", "1,4").split(",") if x.strip()]
MALFORMED_RATE = float(os.environ.get("MALFORMED_RATE", "0.0005"))
DRIFT_MODE = os.environ.get("DRIFT_MODE", "none")  # none | additive | breaking
SKIP_FX = os.environ.get("SKIP_FX", "false").lower() == "true"
FORCE_PRODUCTS = os.environ.get("FORCE_PRODUCTS", "true").lower() == "true"
INCLUDE_UNKNOWN_ENTITIES = os.environ.get("INCLUDE_UNKNOWN_ENTITIES", "true").lower() == "true"
SEED = int(os.environ.get("CHAOS_SEED", "42"))

CATEGORIES = ["Electronics", "Home", "Apparel", "Office", "Fitness"]
REGIONS = ["US", "EU", "UK", "IN"]
SEGMENTS = ["retail", "smb", "enterprise"]

def upload_atomic(bucket: storage.Bucket, folder_prefix: str, filename: str, content: str, row_count: int):
    tmp_path = f"_tmp/{folder_prefix}/{filename}"
    final_path = f"{folder_prefix}/{filename}"
    success_path = f"{folder_prefix}/_SUCCESS"

    tmp_blob = bucket.blob(tmp_path)
    tmp_blob.upload_from_string(content, content_type="text/plain")

    final_blob = bucket.blob(final_path)
    bucket.copy_blob(tmp_blob, bucket, final_path)
    tmp_blob.delete()

    checksum = hashlib.sha256(content.encode("utf-8")).hexdigest()
    marker = json.dumps({
        "file": filename,
        "row_count": row_count,
        "sha256": checksum,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    })
    bucket.blob(success_path).upload_from_string(marker, content_type="application/json")
    logger.info(f"Published gs://{bucket.name}/{final_path} ({row_count} rows)")

def fetch_orders_for_date(date_str: str) -> list[dict]:
    if not ORDERS_API_URL or not API_TOKEN:
        return []
    try:
        resp = httpx.get(
            f"{ORDERS_API_URL}/v1/internal/orders-for-date",
            params={"date": date_str, "limit": 20000},
            headers={"Authorization": f"Bearer {API_TOKEN}"},
            timeout=30.0,
        )
        resp.raise_for_status()
        return resp.json().get("data", [])
    except Exception as exc:
        logger.warning(f"Could not query orders-api for {date_str}: {exc}")
        return []

def generate_order_items(bucket: storage.Bucket, date_str: str, rng: random.Random, is_correction: bool = False):
    orders = fetch_orders_for_date(date_str)
    if not orders:
        orders = [
            {"order_id": f"ORD-{i:07d}", "order_total": 100.0, "updated_at": f"{date_str} 10:00:00"}
            for i in range(1, 501)
        ]

    price_col = "price" if DRIFT_MODE == "breaking" else "unit_price"
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["order_id", "item_id", "product_id", "quantity", price_col, "updated_at"])

    row_count = 0
    ts_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if is_correction else f"{date_str} 12:00:00"

    for idx, o in enumerate(orders):
        oid = o["order_id"]
        total = float(o["order_total"])
        qty = 2 if (is_correction and idx % 20 == 0) else 1
        unit_price = round(total / qty, 2)
        pid = "P9999" if (INCLUDE_UNKNOWN_ENTITIES and idx == 0) else f"P{rng.randint(1, 4990):04d}"

        if rng.random() < MALFORMED_RATE:
            kind = idx % 3
            if kind == 0:
                buf.write(f"{oid},ITEM-{idx}-1,{pid},not_a_number,{unit_price},{ts_str}\n")
            elif kind == 1:
                buf.write(f'{oid},ITEM-{idx}-1,{pid},"broken_quote,10.00,{ts_str}\n')
            else:
                buf.write(f"{oid},ITEM-{idx}-1,{pid}\n")
            row_count += 1
            continue

        writer.writerow([oid, f"ITEM-{oid}-1", pid, qty, f"{unit_price:.2f}", ts_str])
        row_count += 1

    # Add 5 items whose orders have NOT appeared in orders-api yet (Scenario 5/6)
    for k in range(1, 6):
        writer.writerow([f"ORD-FUTURE-{date_str}-{k}", f"ITEM-FUT-{k}", "P0001", 1, "75.00", ts_str])
        row_count += 1

    upload_atomic(bucket, f"order_items/dt={date_str}", "order_items.csv", buf.getvalue(), row_count)

def generate_customers(bucket: storage.Bucket, date_str: str, rng: random.Random):
    fake = Faker()
    Faker.seed(SEED)
    buf = io.StringIO()
    writer = csv.writer(buf)

    headers = ["customer_id", "name", "email", "phone", "address", "region", "segment", "marketing_consent", "updated_at"]
    if DRIFT_MODE == "additive":
        headers.append("loyalty_tier")
    writer.writerow(headers)

    day_num = int(date_str.replace("-", ""))
    row_count = 0
    # Hold back CUST-000010..CUST-000012 on odd test runs if INCLUDE_UNKNOWN_ENTITIES=true
    skip_ids = {"CUST-000010", "CUST-000011"} if INCLUDE_UNKNOWN_ENTITIES else set()

    for i in range(1, 200001):
        cid = f"CUST-{i:06d}"
        if cid in skip_ids:
            continue
        region = REGIONS[i % len(REGIONS)]
        consent = "Y" if (i % 3 != 0) else "N"
        # Daily ~0.5% change in region or consent
        if (i + day_num) % 200 == 0:
            region = REGIONS[(i + 1) % len(REGIONS)]
            consent = "N" if consent == "Y" else "Y"

        row = [
            cid,
            "Marketplace Hub" if i == 1 else fake.name(),
            f"user{i}@example.com",
            f"+1-555-{100000 + i:06d}",
            f"{i} Main St, Springfield",
            region,
            "enterprise" if i == 1 else SEGMENTS[i % len(SEGMENTS)],
            consent,
            f"{date_str} 09:00:00",
        ]
        if DRIFT_MODE == "additive":
            row.append(["bronze", "silver", "gold"][i % 3])
        writer.writerow(row)
        row_count += 1

    upload_atomic(bucket, f"customers/dt={date_str}", "customers.csv", buf.getvalue(), row_count)

def generate_products(bucket: storage.Bucket, date_str: str):
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["product_id", "product_name", "category", "list_price", "updated_at"])
    row_count = 0
    for i in range(1, 5001):
        pid = f"P{i:04d}"
        if INCLUDE_UNKNOWN_ENTITIES and i >= 4998:
            continue
        cat = CATEGORIES[i % len(CATEGORIES)]
        price = round(25.0 + (i % 20) * 15.0, 2)
        writer.writerow([pid, f"Product {i}", cat, f"{price:.2f}", f"{date_str} 00:00:00"])
        row_count += 1
    upload_atomic(bucket, f"products/dt={date_str}", "products.csv", buf.getvalue(), row_count)

def generate_fx_rates(bucket: storage.Bucket, date_str: str):
    if SKIP_FX:
        logger.warning(f"SKIP_FX=true: skipping fx_rates for {date_str}")
        return
    rates = {
        "date": date_str,
        "base": "USD",
        "rates_to_usd": {"USD": 1.0, "EUR": 1.08, "GBP": 1.26, "INR": 0.012},
    }
    upload_atomic(bucket, f"fx_rates/dt={date_str}", "fx_rates.json", json.dumps(rates, indent=2), 4)

def main():
    client = storage.Client()
    bucket = client.bucket(LANDING_BUCKET)
    rng = random.Random(SEED)

    generate_order_items(bucket, TARGET_DATE, rng, is_correction=False)
    target_dt = datetime.strptime(TARGET_DATE, "%Y-%m-%d")
    for d in CORRECTION_DAYS:
        corr_date = (target_dt - timedelta(days=d)).strftime("%Y-%m-%d")
        generate_order_items(bucket, corr_date, rng, is_correction=True)

    generate_customers(bucket, TARGET_DATE, rng)
    if FORCE_PRODUCTS or target_dt.weekday() == 6:  # Sunday = 6
        generate_products(bucket, TARGET_DATE)
    generate_fx_rates(bucket, TARGET_DATE)

if __name__ == "__main__":
    main()

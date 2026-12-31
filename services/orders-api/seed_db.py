import os
import random
import sqlite3
from datetime import datetime, timedelta, timezone

DB_PATH = os.environ.get("DB_PATH", "/app/orders.db")
TOTAL_ORDERS = int(os.environ.get("SEED_ORDERS", "1000000"))
STATUSES = ["placed", "completed", "cancelled", "refunded"]
STATUS_WEIGHTS = [0.15, 0.70, 0.08, 0.07]
CURRENCIES = ["USD", "EUR", "GBP", "INR"]
CURRENCY_WEIGHTS = [0.55, 0.20, 0.15, 0.10]

def main():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("PRAGMA journal_mode=OFF;")
    cur.execute("PRAGMA synchronous=OFF;")
    cur.execute("""
        CREATE TABLE orders (
            order_id TEXT PRIMARY KEY,
            customer_id TEXT NOT NULL,
            order_status TEXT NOT NULL,
            order_total REAL NOT NULL,
            currency TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
    """)

    rng = random.Random(42)
    end_dt = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start_dt = end_dt - timedelta(days=60)

    batch = []
    for i in range(1, TOTAL_ORDERS + 1):
        order_id = f"ORD-{i:07d}"
        # 5% skew to single marketplace customer CUST-000001
        if rng.random() < 0.05:
            customer_id = "CUST-000001"
        else:
            customer_id = f"CUST-{rng.randint(2, 200000):06d}"

        status = rng.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0]
        currency = rng.choices(CURRENCIES, weights=CURRENCY_WEIGHTS, k=1)[0]
        # Deterministic total aligned with item prices (1-3 items * round prices)
        total = round(rng.randint(1, 5) * rng.choice([25.0, 50.0, 100.0, 150.0, 250.0]), 2)

        sec_offset = rng.randint(0, 60 * 86400 - 1)
        created_dt = start_dt + timedelta(seconds=sec_offset)
        update_lag = rng.randint(60, 7200) if status != "placed" else 0
        updated_dt = min(end_dt, created_dt + timedelta(seconds=update_lag))

        batch.append((
            order_id,
            customer_id,
            status,
            total,
            currency,
            created_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            updated_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        ))

        if len(batch) >= 50000:
            cur.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)", batch)
            conn.commit()
            batch.clear()

    if batch:
        cur.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)", batch)
        conn.commit()

    cur.execute("CREATE INDEX idx_orders_updated ON orders(updated_at, order_id)")
    conn.commit()
    conn.close()
    print(f"Seeded {TOTAL_ORDERS} orders into {DB_PATH}")

if __name__ == "__main__":
    main()

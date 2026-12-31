import base64
import json
import logging
import os
import random
import sqlite3
import sys
import threading
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response
from google.cloud import storage
from pydantic import BaseModel

# --- Structured JSON Logging ---
class JsonFormatter(logging.Formatter):
    def format(self, record):
        payload = {
            "severity": record.levelname,
            "service": "orders-api",
            "message": record.getMessage(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        if hasattr(record, "extra_fields"):
            payload.update(record.extra_fields)
        return json.dumps(payload)

handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(JsonFormatter())
logger = logging.getLogger("orders-api")
logger.setLevel(logging.INFO)
logger.handlers = [handler]

# --- Config ---
DB_PATH = os.environ.get("DB_PATH", "/app/orders.db")
API_TOKEN = os.environ.get("API_TOKEN", "dev-local-token").strip()
ARTIFACTS_BUCKET = os.environ.get("ARTIFACTS_BUCKET", "")
MUTATIONS_BLOB = "state/order_mutations.json"

CHAOS_CONFIG = {
    "enabled": os.environ.get("CHAOS_ENABLED", "true").lower() == "true",
    "rate_429": float(os.environ.get("CHAOS_429_RATE", "0.10")),
    "rate_5xx": float(os.environ.get("CHAOS_5XX_RATE", "0.03")),
    "rate_slow": float(os.environ.get("CHAOS_SLOW_RATE", "0.005")),
    "rate_dup_page": float(os.environ.get("CHAOS_DUP_PAGE_RATE", "0.05")),
    "rate_limit_rps": int(os.environ.get("RATE_LIMIT_RPS", "5")),
    "seed": int(os.environ.get("CHAOS_SEED", "42")),
}

rng = random.Random(CHAOS_CONFIG["seed"])
rate_lock = threading.Lock()
token_windows: dict[str, deque] = {}
db_lock = threading.Lock()

def load_mutations_from_gcs():
    if not ARTIFACTS_BUCKET:
        return
    try:
        client = storage.Client()
        blob = client.bucket(ARTIFACTS_BUCKET).blob(MUTATIONS_BLOB)
        if not blob.exists():
            return
        rows = json.loads(blob.download_as_text())
        with db_lock:
            conn = sqlite3.connect(DB_PATH, timeout=30)
            conn.executemany(
                "INSERT OR REPLACE INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        r["order_id"], r["customer_id"], r["order_status"],
                        r["order_total"], r["currency"], r["created_at"], r["updated_at"]
                    )
                    for r in rows
                ],
            )
            conn.commit()
            conn.close()
        logger.info(f"Loaded {len(rows)} persisted mutations from GCS")
    except Exception as exc:
        logger.warning(f"Failed loading GCS mutations: {exc}")

def save_mutations_to_gcs(new_rows: list[dict]):
    if not ARTIFACTS_BUCKET or not new_rows:
        return
    try:
        client = storage.Client()
        blob = client.bucket(ARTIFACTS_BUCKET).blob(MUTATIONS_BLOB)
        existing = {}
        if blob.exists():
            for r in json.loads(blob.download_as_text()):
                existing[r["order_id"]] = r
        for r in new_rows:
            existing[r["order_id"]] = r
        blob.upload_from_string(json.dumps(list(existing.values())), content_type="application/json")
    except Exception as exc:
        logger.warning(f"Failed saving GCS mutations: {exc}")

@asynccontextmanager
async def lifespan(app: FastAPI):
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.close()
    load_mutations_from_gcs()
    yield

app = FastAPI(
    title="E-Commerce Orders API",
    version="1.0.0",
    description="Simulated upstream Orders REST API with configurable chaos and rate limiting.",
    lifespan=lifespan,
)

def verify_bearer(authorization: Optional[str] = Header(default=None)) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing Bearer token")
    token = authorization.split(" ", 1)[1].strip()
    if token != API_TOKEN:
        raise HTTPException(status_code=401, detail="Invalid token")
    return token

def enforce_rate_limit(token: str):
    now = time.monotonic()
    limit = CHAOS_CONFIG["rate_limit_rps"]
    with rate_lock:
        win = token_windows.setdefault(token, deque())
        while win and (now - win[0]) > 1.0:
            win.popleft()
        if len(win) >= limit:
            raise HTTPException(status_code=429, detail="Rate limit exceeded", headers={"Retry-After": "1"})
        win.append(now)

def normalize_iso(ts: str) -> str:
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")

@app.get("/health")
def health():
    conn = sqlite3.connect(DB_PATH, timeout=15)
    cnt = conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    conn.close()
    return {"status": "ok", "order_count": cnt, "chaos_enabled": CHAOS_CONFIG["enabled"]}

@app.get("/v1/orders")
def get_orders(
    response: Response,
    updated_after: str = Query(..., description="Inclusive ISO-8601 UTC start"),
    updated_before: str = Query(..., description="Exclusive ISO-8601 UTC end"),
    page_size: int = Query(500, ge=1, le=1000),
    page_token: Optional[str] = Query(default=None),
    token: str = Depends(verify_bearer),
):
    enforce_rate_limit(token)

    if CHAOS_CONFIG["enabled"]:
        roll = rng.random()
        if roll < CHAOS_CONFIG["rate_429"]:
            raise HTTPException(status_code=429, detail="Simulated rate limit", headers={"Retry-After": "1"})
        if roll < CHAOS_CONFIG["rate_429"] + CHAOS_CONFIG["rate_5xx"]:
            code = rng.choice([500, 503])
            raise HTTPException(status_code=code, detail=f"Simulated upstream {code}")
        if rng.random() < CHAOS_CONFIG["rate_slow"]:
            time.sleep(31)

    start_iso = normalize_iso(updated_after)
    end_iso = normalize_iso(updated_before)

    last_ts, last_id, prev_row = "", "", None
    if page_token:
        try:
            cursor = json.loads(base64.urlsafe_b64decode(page_token.encode()).decode())
            last_ts = cursor.get("ts", "")
            last_id = cursor.get("id", "")
            prev_row = cursor.get("prev")
        except Exception:
            raise HTTPException(status_code=400, detail="Invalid page_token")

    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    if last_ts:
        sql = """
            SELECT * FROM orders
            WHERE updated_at >= ? AND updated_at < ?
              AND (updated_at > ? OR (updated_at = ? AND order_id > ?))
            ORDER BY updated_at ASC, order_id ASC
            LIMIT ?
        """
        params = (start_iso, end_iso, last_ts, last_ts, last_id, page_size + 1)
    else:
        sql = """
            SELECT * FROM orders
            WHERE updated_at >= ? AND updated_at < ?
            ORDER BY updated_at ASC, order_id ASC
            LIMIT ?
        """
        params = (start_iso, end_iso, page_size + 1)

    rows = [dict(r) for r in conn.execute(sql, params).fetchall()]
    conn.close()

    has_more = len(rows) > page_size
    page_rows = rows[:page_size]

    next_token = None
    if has_more and page_rows:
        tail = page_rows[-1]
        cursor_obj = {"ts": tail["updated_at"], "id": tail["order_id"], "prev": tail}
        next_token = base64.urlsafe_b64encode(json.dumps(cursor_obj).encode()).decode()

    # Chaos: repeat last record of previous page at start of this page
    if CHAOS_CONFIG["enabled"] and prev_row and rng.random() < CHAOS_CONFIG["rate_dup_page"]:
        page_rows = [prev_row] + page_rows

    return {"data": page_rows, "next_page_token": next_token}

@app.get("/v1/internal/orders-for-date")
def orders_for_date(
    date: str = Query(..., description="YYYY-MM-DD"),
    limit: int = Query(20000, ge=1, le=50000),
    token: str = Depends(verify_bearer),
):
    """Clean internal endpoint used by file-generator to align order_items with real orders."""
    start_iso = f"{date}T00:00:00Z"
    end_dt = datetime.fromisoformat(f"{date}T00:00:00+00:00") + timedelta(days=1)
    end_iso = end_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    rows = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM orders WHERE created_at >= ? AND created_at < ? ORDER BY order_id LIMIT ?",
            (start_iso, end_iso, limit),
        ).fetchall()
    ]
    conn.close()
    return {"date": date, "data": rows}

class ChaosUpdate(BaseModel):
    enabled: Optional[bool] = None
    rate_429: Optional[float] = None
    rate_5xx: Optional[float] = None
    rate_slow: Optional[float] = None
    rate_dup_page: Optional[float] = None
    rate_limit_rps: Optional[int] = None

@app.post("/v1/admin/chaos")
def update_chaos(cfg: ChaosUpdate, token: str = Depends(verify_bearer)):
    for k, v in cfg.model_dump(exclude_none=True).items():
        CHAOS_CONFIG[k] = v
    return {"chaos": CHAOS_CONFIG}

class MutateOrderRequest(BaseModel):
    order_id: Optional[str] = None
    days_old: int = 20
    new_status: str = "refunded"

@app.post("/v1/admin/mutate")
def mutate_order(req: MutateOrderRequest, token: str = Depends(verify_bearer)):
    """Demo helper for Scenario 4: updates an order from N days ago to a new status."""
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with db_lock:
        conn = sqlite3.connect(DB_PATH, timeout=30)
        conn.row_factory = sqlite3.Row
        if req.order_id:
            row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (req.order_id,)).fetchone()
        else:
            target_day = (datetime.now(timezone.utc) - timedelta(days=req.days_old)).strftime("%Y-%m-%d")
            row = conn.execute(
                "SELECT * FROM orders WHERE created_at LIKE ? AND order_status = 'completed' LIMIT 1",
                (f"{target_day}%",),
            ).fetchone()
        if not row:
            conn.close()
            raise HTTPException(status_code=404, detail="No matching order found")
        updated = dict(row)
        updated["order_status"] = req.new_status
        updated["updated_at"] = now_iso
        conn.execute(
            "UPDATE orders SET order_status = ?, updated_at = ? WHERE order_id = ?",
            (req.new_status, now_iso, updated["order_id"]),
        )
        conn.commit()
        conn.close()
    save_mutations_to_gcs([updated])
    logger.info(f"Mutated order {updated['order_id']} -> {req.new_status}")
    return {"mutated": updated}

@app.post("/v1/admin/tick")
def simulate_tick(new_count: int = 25, update_count: int = 10, token: str = Depends(verify_bearer)):
    """Background tick: inserts new orders for today and updates orders up to 30 days old."""
    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    mutated = []
    with db_lock:
        conn = sqlite3.connect(DB_PATH, timeout=30)
        conn.row_factory = sqlite3.Row
        for _ in range(new_count):
            oid = f"ORD-LIVE-{uuid.uuid4().hex[:8].upper()}"
            cid = "CUST-000001" if rng.random() < 0.05 else f"CUST-{rng.randint(2, 200000):06d}"
            row = {
                "order_id": oid,
                "customer_id": cid,
                "order_status": "placed",
                "order_total": float(rng.choice([50.0, 100.0, 150.0, 300.0])),
                "currency": rng.choice(["USD", "EUR", "GBP", "INR"]),
                "created_at": now_iso,
                "updated_at": now_iso,
            }
            conn.execute(
                "INSERT OR REPLACE INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)",
                (row["order_id"], row["customer_id"], row["order_status"],
                 row["order_total"], row["currency"], row["created_at"], row["updated_at"]),
            )
            mutated.append(row)

        cutoff = (now_dt - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
        candidates = conn.execute(
            "SELECT * FROM orders WHERE created_at >= ? AND order_status IN ('placed', 'completed') ORDER BY RANDOM() LIMIT ?",
            (cutoff, update_count),
        ).fetchall()
        for c in candidates:
            row = dict(c)
            row["order_status"] = "completed" if row["order_status"] == "placed" else rng.choice(["refunded", "cancelled"])
            row["updated_at"] = now_iso
            conn.execute(
                "UPDATE orders SET order_status = ?, updated_at = ? WHERE order_id = ?",
                (row["order_status"], now_iso, row["order_id"]),
            )
            mutated.append(row)

        conn.commit()
        conn.close()
    save_mutations_to_gcs(mutated)
    return {"created": new_count, "updated": len(mutated) - new_count}

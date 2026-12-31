import concurrent.futures
import hashlib
import json
import logging
import os
import random
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

import httpx
from google.api_core.exceptions import PreconditionFailed
from google.cloud import storage

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class JsonFormatter(logging.Formatter):
    def format(self, record):
        payload = {
            "severity": record.levelname,
            "service": "orders-extractor",
            "run_id": getattr(record, "run_id", None),
            "message": record.getMessage(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        return json.dumps(payload)


def get_logger(run_id: str = "init") -> logging.LoggerAdapter:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    base = logging.getLogger("orders-extractor")
    base.setLevel(logging.INFO)
    base.handlers = [handler]
    return logging.LoggerAdapter(base, {"run_id": run_id})


def compute_window(
    logical_date: Optional[str] = None,
    window_hours: int = 1,
    window_start: Optional[str] = None,
    window_end: Optional[str] = None,
) -> tuple[str, str]:
    """Derives [updated_after, updated_before) strictly from Airflow logical date or explicit bounds."""
    if window_start and window_end:
        start_dt = datetime.fromisoformat(window_start.replace("Z", "+00:00")).astimezone(timezone.utc)
        end_dt = datetime.fromisoformat(window_end.replace("Z", "+00:00")).astimezone(timezone.utc)
    elif logical_date:
        clean = logical_date.replace("Z", "+00:00")
        if len(clean) == 10:
            start_dt = datetime.fromisoformat(f"{clean}T00:00:00+00:00")
        else:
            start_dt = datetime.fromisoformat(clean).astimezone(timezone.utc)
        end_dt = start_dt + timedelta(hours=window_hours)
    else:
        raise ValueError("Supply LOGICAL_DATE or both WINDOW_START and WINDOW_END (never wall-clock time).")

    if end_dt <= start_dt:
        raise ValueError(f"Invalid window: {start_dt.isoformat()} >= {end_dt.isoformat()}")

    return start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"), end_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


class TokenBucketRateLimiter:
    """Thread-safe client-side rate limiter shared across single or parallel backfill extractions."""

    def __init__(self, rps: float, time_fn: Callable[[], float] = time.monotonic, sleep_fn: Callable[[float], None] = time.sleep):
        if rps <= 0:
            raise ValueError("rps must be > 0")
        self.min_interval = 1.0 / rps
        self._time_fn = time_fn
        self._sleep_fn = sleep_fn
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    def acquire(self):
        with self._lock:
            now = self._time_fn()
            if now < self._next_allowed:
                wait = self._next_allowed - now
                self._next_allowed += self.min_interval
            else:
                wait = 0.0
                self._next_allowed = now + self.min_interval
        if wait > 0:
            self._sleep_fn(wait)


def fetch_page_with_retry(
    client: httpx.Client,
    url: str,
    headers: dict[str, str],
    params: dict[str, str],
    rate_limiter: TokenBucketRateLimiter,
    max_retries: int = 8,
    base_delay: float = 0.5,
    max_delay: float = 16.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    rng: Optional[random.Random] = None,
    log: Optional[logging.LoggerAdapter] = None,
) -> dict:
    """Fetches one API page with bounded exponential backoff, jitter, and Retry-After support."""
    rng = rng or random.Random()
    log = log or get_logger()
    last_exc: Optional[Exception] = None

    for attempt in range(max_retries + 1):
        rate_limiter.acquire()
        try:
            resp = client.get(url, headers=headers, params=params, timeout=35.0)
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            last_exc = exc
            if attempt == max_retries:
                raise
            delay = min(max_delay, base_delay * (2 ** attempt)) + rng.uniform(0.0, 0.25)
            log.warning(f"Network error ({exc}); retrying in {delay:.2f}s (attempt {attempt + 1})")
            sleep_fn(delay)
            continue

        if resp.status_code == 200:
            return resp.json()

        if resp.status_code not in RETRYABLE_STATUS_CODES:
            resp.raise_for_status()

        if attempt == max_retries:
            resp.raise_for_status()

        retry_after = resp.headers.get("Retry-After")
        delay = None
        if retry_after:
            try:
                delay = float(retry_after) + rng.uniform(0.05, 0.25)
            except ValueError:
                delay = None
        if delay is None:
            delay = min(max_delay, base_delay * (2 ** attempt)) + rng.uniform(0.0, 0.25)

        log.warning(f"HTTP {resp.status_code} on attempt {attempt + 1}; sleeping {delay:.2f}s")
        sleep_fn(delay)

    raise RuntimeError(f"Exhausted retries: {last_exc}")


def deduplicate_orders(records: list[dict]) -> list[dict]:
    """Deterministically deduplicates records by order_id keeping the latest updated_at."""
    by_id: dict[str, dict] = {}
    for rec in records:
        oid = rec["order_id"]
        prev = by_id.get(oid)
        if prev is None or rec["updated_at"] >= prev["updated_at"]:
            by_id[oid] = rec
    return [by_id[k] for k in sorted(by_id.keys())]


class GCSPublisher:
    """Handles staging writes, distributed window locking (Scenario 10), and atomic promotion."""

    def __init__(self, bucket_name: str, client: Optional[storage.Client] = None):
        self.client = client or storage.Client()
        self.bucket = self.client.bucket(bucket_name)

    def acquire_lock(self, lock_path: str, run_id: str):
        blob = self.bucket.blob(lock_path)
        try:
            blob.upload_from_string(
                json.dumps({"run_id": run_id, "locked_at": datetime.now(timezone.utc).isoformat()}),
                content_type="application/json",
                if_generation_match=0,
            )
        except PreconditionFailed as exc:
            raise RuntimeError(f"Concurrent extraction already holds lock {lock_path}") from exc

    def release_lock(self, lock_path: str):
        blob = self.bucket.blob(lock_path)
        if blob.exists():
            blob.delete()

    def write_text(self, path: str, content: str, content_type: str = "application/json"):
        self.bucket.blob(path).upload_from_string(content, content_type=content_type)

    def delete_prefix(self, prefix: str):
        for blob in self.client.list_blobs(self.bucket, prefix=prefix):
            blob.delete()


def run_extraction(
    orders_api_url: str,
    api_token: str,
    publisher: GCSPublisher,
    window_start: str,
    window_end: str,
    run_id: str,
    page_size: int = 500,
    max_rps: float = 4.0,
    fail_after_page: int = 0,
    http_client: Optional[httpx.Client] = None,
    rate_limiter: Optional[TokenBucketRateLimiter] = None,
) -> dict:
    """Extracts all pages into staging, deduplicates, and atomically publishes manifest + _SUCCESS."""
    log = get_logger(run_id)
    window_key = f"{window_start.replace(':', '')}_{window_end.replace(':', '')}"
    dt_part = window_start[:10]
    hour_part = window_start[11:13]
    staging_prefix = f"_staging/orders/{window_key}/{run_id}"
    final_prefix = f"orders/dt={dt_part}/hr={hour_part}/{window_key}"
    lock_path = f"_locks/orders_{window_key}.lock"

    publisher.acquire_lock(lock_path, run_id)
    owned_client = http_client is None
    client = http_client or httpx.Client()
    limiter = rate_limiter or TokenBucketRateLimiter(rps=max_rps)

    try:
        headers = {"Authorization": f"Bearer {api_token}"}
        url = f"{orders_api_url.rstrip('/')}/v1/orders"

        all_records: list[dict] = []
        page_num = 0
        page_token: Optional[str] = None

        while True:
            page_num += 1
            params = {
                "updated_after": window_start,
                "updated_before": window_end,
                "page_size": str(page_size),
            }
            if page_token:
                params["page_token"] = page_token

            payload = fetch_page_with_retry(client, url, headers, params, limiter, log=log)
            page_rows = payload.get("data", [])
            all_records.extend(page_rows)

            publisher.write_text(f"{staging_prefix}/pages/page_{page_num:04d}.json", json.dumps(payload))
            log.info(f"Staged page {page_num} ({len(page_rows)} rows) for {window_key}")

            if fail_after_page > 0 and page_num >= fail_after_page:
                raise RuntimeError(f"Simulated crash after page {page_num} (FAIL_AFTER_PAGE={fail_after_page})")

            page_token = payload.get("next_page_token")
            if not page_token:
                break

        deduped = deduplicate_orders(all_records)
        jsonl_body = "\n".join(json.dumps({**r, "_extract_run_id": run_id}) for r in deduped)
        if jsonl_body:
            jsonl_body += "\n"

        sha256 = hashlib.sha256(
            "\n".join(json.dumps(r, sort_keys=True) for r in deduped).encode("utf-8")
        ).hexdigest()

        manifest = {
            "run_id": run_id,
            "window_start": window_start,
            "window_end": window_end,
            "total_pages": page_num,
            "raw_record_count": len(all_records),
            "deduped_record_count": len(deduped),
            "data_sha256": sha256,
            "completed_at": datetime.now(timezone.utc).isoformat(),
        }

        publisher.delete_prefix(final_prefix)
        publisher.write_text(f"{final_prefix}/orders.jsonl", jsonl_body, content_type="application/x-ndjson")
        publisher.write_text(f"{final_prefix}/_MANIFEST.json", json.dumps(manifest, indent=2))
        publisher.write_text(f"{final_prefix}/_SUCCESS", json.dumps({"run_id": run_id, "sha256": sha256}))
        publisher.delete_prefix(staging_prefix)

        log.info(f"Published {len(deduped)} unique orders across {page_num} pages to {final_prefix}")
        return manifest
    finally:
        if owned_client:
            client.close()
        publisher.release_lock(lock_path)


def main():
    run_id = os.environ.get("RUN_ID") or f"ext-{uuid.uuid4().hex[:12]}"
    publisher = GCSPublisher(os.environ["RAW_BUCKET"])
    max_rps = float(os.environ.get("MAX_RPS", "4.0"))
    page_size = int(os.environ.get("PAGE_SIZE", "500"))
    fail_after_page = int(os.environ.get("FAIL_AFTER_PAGE", "0"))
    orders_api_url = os.environ["ORDERS_API_URL"]
    api_token = os.environ["API_TOKEN"].strip()

    backfill_start = os.environ.get("BACKFILL_START_DATE")
    backfill_end = os.environ.get("BACKFILL_END_DATE")

    # Parallel backfill mode (Scenario 3): shares one client-side rate limiter across threads
    if backfill_start and backfill_end:
        start_d = datetime.strptime(backfill_start, "%Y-%m-%d").date()
        end_d = datetime.strptime(backfill_end, "%Y-%m-%d").date()
        dates = []
        cur = start_d
        while cur <= end_d:
            dates.append(cur.strftime("%Y-%m-%d"))
            cur += timedelta(days=1)

        shared_limiter = TokenBucketRateLimiter(rps=max_rps)
        workers = int(os.environ.get("BACKFILL_WORKERS", "4"))

        def _extract_day(d: str):
            ws, we = compute_window(logical_date=d, window_hours=24)
            return run_extraction(
                orders_api_url, api_token, publisher, ws, we,
                run_id=f"{run_id}-{d}", page_size=page_size,
                rate_limiter=shared_limiter,
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(_extract_day, dates))
        get_logger(run_id).info(f"Completed parallel backfill for {len(results)} days")
        return

    window_start, window_end = compute_window(
        logical_date=os.environ.get("LOGICAL_DATE"),
        window_hours=int(os.environ.get("WINDOW_HOURS", "1")),
        window_start=os.environ.get("WINDOW_START"),
        window_end=os.environ.get("WINDOW_END"),
    )
    run_extraction(
        orders_api_url=orders_api_url,
        api_token=api_token,
        publisher=publisher,
        window_start=window_start,
        window_end=window_end,
        run_id=run_id,
        page_size=page_size,
        max_rps=max_rps,
        fail_after_page=fail_after_page,
    )


if __name__ == "__main__":
    main()

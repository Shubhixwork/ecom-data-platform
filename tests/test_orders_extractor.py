import concurrent.futures
import sys
from pathlib import Path
import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "orders-extractor"))
import extractor


class InMemoryPublisher:
    def __init__(self):
        self.files: dict[str, str] = {}
        self.locks: set[str] = set()

    def acquire_lock(self, lock_path: str, run_id: str):
        if lock_path in self.locks:
            raise RuntimeError(f"Concurrent lock held: {lock_path}")
        self.locks.add(lock_path)

    def release_lock(self, lock_path: str):
        self.locks.discard(lock_path)

    def write_text(self, path: str, content: str, content_type: str = "application/json"):
        self.files[path] = content

    def delete_prefix(self, prefix: str):
        for k in [k for k in self.files if k.startswith(prefix)]:
            del self.files[k]


def test_compute_window_from_logical_date():
    start, end = extractor.compute_window(logical_date="2026-12-01T10:00:00Z", window_hours=1)
    assert start == "2026-12-01T10:00:00Z"
    assert end == "2026-12-01T11:00:00Z"

    start_d, end_d = extractor.compute_window(logical_date="2026-12-01", window_hours=24)
    assert start_d == "2026-12-01T00:00:00Z"
    assert end_d == "2026-12-02T00:00:00Z"

    with pytest.raises(ValueError):
        extractor.compute_window()


def test_retry_backoff_and_retry_after():
    attempts = {"count": 0}
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if attempts["count"] == 1:
            return httpx.Response(429, headers={"Retry-After": "2"})
        if attempts["count"] == 2:
            return httpx.Response(503)
        return httpx.Response(
            200,
            json={"data": [{"order_id": "ORD-1", "updated_at": "2026-12-01T00:10:00Z"}], "next_page_token": None},
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    limiter = extractor.TokenBucketRateLimiter(rps=100.0, sleep_fn=lambda _: None)

    result = extractor.fetch_page_with_retry(
        client, "https://mock/v1/orders", {}, {}, limiter, sleep_fn=sleeps.append
    )
    assert len(result["data"]) == 1
    assert attempts["count"] == 3
    assert sleeps[0] >= 2.0


def test_non_retryable_401_fails_immediately():
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        return httpx.Response(401, json={"detail": "Unauthorized"})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    limiter = extractor.TokenBucketRateLimiter(rps=100.0, sleep_fn=lambda _: None)

    with pytest.raises(httpx.HTTPStatusError):
        extractor.fetch_page_with_retry(client, "https://mock/v1/orders", {}, {}, limiter, sleep_fn=lambda _: None)
    assert attempts["count"] == 1


def test_rate_limiter_spaces_concurrent_calls():
    clock = {"t": 0.0}
    waits: list[float] = []
    limiter = extractor.TokenBucketRateLimiter(rps=5.0, time_fn=lambda: clock["t"], sleep_fn=waits.append)

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda _: limiter.acquire(), range(5)))

    assert len(waits) == 4
    assert max(waits) >= 0.79  # 5th call spaced by 4 * 0.2s = 0.8s


def test_pagination_partial_crash_and_idempotency():
    pages = {
        None: {
            "data": [
                {"order_id": "ORD-1", "updated_at": "2026-12-01T00:05:00Z"},
                {"order_id": "ORD-2", "updated_at": "2026-12-01T00:10:00Z"},
            ],
            "next_page_token": "p2",
        },
        "p2": {
            "data": [
                {"order_id": "ORD-2", "updated_at": "2026-12-01T00:10:00Z"},
                {"order_id": "ORD-3", "updated_at": "2026-12-01T00:15:00Z"},
            ],
            "next_page_token": None,
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        token = request.url.params.get("page_token")
        return httpx.Response(200, json=pages[token])

    pub = InMemoryPublisher()
    client = httpx.Client(transport=httpx.MockTransport(handler))

    with pytest.raises(RuntimeError, match="Simulated crash"):
        extractor.run_extraction(
            "https://mock", "tok", pub,
            "2026-12-01T00:00:00Z", "2026-12-01T01:00:00Z",
            run_id="run-crash", max_rps=100.0, fail_after_page=1, http_client=client
        )
    assert not any(k.startswith("orders/") for k in pub.files)

    m1 = extractor.run_extraction(
        "https://mock", "tok", pub,
        "2026-12-01T00:00:00Z", "2026-12-01T01:00:00Z",
        run_id="run-clean-1", max_rps=100.0, http_client=client
    )
    assert m1["raw_record_count"] == 4
    assert m1["deduped_record_count"] == 3
    assert "orders/dt=2026-12-01/hr=00/2026-12-01T000000Z_2026-12-01T010000Z/_SUCCESS" in pub.files

    m2 = extractor.run_extraction(
        "https://mock", "tok", pub,
        "2026-12-01T00:00:00Z", "2026-12-01T01:00:00Z",
        run_id="run-clean-2", max_rps=100.0, http_client=client
    )
    assert m1["data_sha256"] == m2["data_sha256"]

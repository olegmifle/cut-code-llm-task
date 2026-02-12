from __future__ import annotations

import asyncio
import time

import pytest

from .helpers import percentile_ms

pytestmark = pytest.mark.asyncio


async def _send_one(api_client, api_base_url: str, headers: dict[str, str], body: dict, semaphore: asyncio.Semaphore):
    async with semaphore:
        started = time.perf_counter()
        response = await api_client.post(f"{api_base_url}/events", headers=headers, json=body)
        latency_ms = (time.perf_counter() - started) * 1000.0
    return response.status_code, latency_ms


async def test_perf_smoke_100_requests_concurrency_10(
    api_client,
    api_base_url,
    event_factory,
    perf_p95_ms,
):
    client_id = event_factory.client_id
    semaphore = asyncio.Semaphore(10)

    jobs = []
    for i in range(100):
        headers = event_factory.headers(client_id=client_id)
        body = event_factory.next_event(payload={"perf": i}).as_json()
        jobs.append(_send_one(api_client, api_base_url, headers, body, semaphore))

    results = await asyncio.gather(*jobs)
    statuses = [status for status, _ in results]
    latencies_ms = [latency for _, latency in results]

    if any(status == 429 for status in statuses):
        pytest.skip(
            "Performance smoke skipped because API rate limiting interfered (got 429 while running 100x/10)."
        )

    server_errors = [s for s in statuses if 500 <= s <= 599]
    assert not server_errors, f"Performance smoke must not produce 5xx, got statuses={statuses}"

    p95 = percentile_ms(latencies_ms, 95)
    assert p95 < perf_p95_ms, (
        f"p95 latency must be < {perf_p95_ms}ms, got p95={p95:.2f}ms "
        f"(min={min(latencies_ms):.2f}, max={max(latencies_ms):.2f})"
    )

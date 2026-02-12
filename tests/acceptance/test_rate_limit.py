from __future__ import annotations

import pytest

from .helpers import ensure_json

pytestmark = pytest.mark.asyncio


async def test_rate_limit_enforces_10_requests_per_60_seconds_per_client(
    api_client,
    api_base_url,
    event_factory,
):
    client_id = event_factory.client_id
    statuses = []
    first_429_response = None

    for i in range(11):
        headers = event_factory.headers(client_id=client_id)
        event = event_factory.next_event(payload={"rate": i})
        response = await api_client.post(f"{api_base_url}/events", headers=headers, json=event.as_json())
        statuses.append(response.status_code)
        if response.status_code == 429 and first_429_response is None:
            first_429_response = response

    assert first_429_response is not None, (
        f"Expected at least one 429 when sending 11 requests for one client, got statuses={statuses}"
    )

    retry_after_raw = first_429_response.headers.get("Retry-After")
    assert retry_after_raw is not None, "429 response must include Retry-After header"
    assert retry_after_raw.isdigit(), f"Retry-After must be integer seconds, got {retry_after_raw!r}"
    assert int(retry_after_raw) >= 1, f"Retry-After must be >= 1, got {retry_after_raw}"

    payload = ensure_json(first_429_response)
    assert payload.get("error") == "too_many_requests", (
        f"Expected error=too_many_requests, got payload={payload}"
    )
    assert isinstance(payload.get("retry_after"), int), (
        f"Expected integer retry_after in payload, got payload={payload}"
    )
    assert payload["retry_after"] >= 1, f"Expected retry_after >= 1, got {payload['retry_after']}"

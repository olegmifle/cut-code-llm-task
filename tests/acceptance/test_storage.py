from __future__ import annotations

import asyncio

import pytest

from .helpers import (
    ensure_json,
    event_record_matches_input,
    post_event,
    post_events_by_request_keys,
)

pytestmark = pytest.mark.asyncio


async def _wait_events_by_request_keys(
    api_client,
    api_base_url: str,
    request_keys: list[str],
    expected_at_least: int,
    timeout_s: float = 3.0,
):
    deadline = asyncio.get_running_loop().time() + timeout_s
    last_payload = {"events": [], "count": 0}
    while True:
        response, payload = await post_events_by_request_keys(
            api_client,
            api_base_url,
            request_keys=request_keys,
        )
        assert response.status_code == 200, (
            f"/events/by-request-keys must return 200, got {response.status_code}, body={payload}"
        )
        events = payload.get("events")
        count = payload.get("count")
        assert isinstance(events, list), f"Expected list in payload.events, got payload={payload}"
        assert isinstance(count, int), f"Expected int in payload.count, got payload={payload}"
        last_payload = payload
        if count >= expected_at_least:
            return payload
        if asyncio.get_running_loop().time() >= deadline:
            return last_payload
        await asyncio.sleep(0.1)


async def test_regular_flow_data_is_saved_and_returned_by_request_keys(
    api_client,
    api_base_url,
    event_factory,
):
    event = event_factory.next_event(payload={"kind": "storage-check", "v": 1})
    headers = event_factory.headers()
    request_key = headers["X-Request-Key"]

    response, payload = await post_event(api_client, api_base_url, headers, event.as_json())
    assert response.status_code == 201, f"Expected 201, got {response.status_code}, body={payload}"

    fetched = await _wait_events_by_request_keys(
        api_client,
        api_base_url,
        request_keys=[request_key],
        expected_at_least=1,
    )
    assert fetched["count"] == 1, f"Expected exactly one stored event, got payload={fetched}"
    assert len(fetched["events"]) == 1, f"Expected one event in payload.events, got payload={fetched}"

    stored = fetched["events"][0]
    assert event_record_matches_input(stored, event.as_json()), (
        f"Stored event must match input body exactly: stored={stored}, input={event.as_json()}"
    )


async def test_idempotency_does_not_create_extra_data_in_by_request_keys(
    api_client,
    api_base_url,
    event_factory,
):
    event = event_factory.next_event(payload={"kind": "idempotency-check", "v": 1})
    headers = event_factory.headers()
    request_key = headers["X-Request-Key"]

    first_response, first_payload = await post_event(api_client, api_base_url, headers, event.as_json())
    second_response, second_payload = await post_event(api_client, api_base_url, headers, event.as_json())

    assert first_response.status_code == 201, f"Expected first status 201, got {first_response.status_code}"
    assert second_response.status_code == 200, f"Expected replay status 200, got {second_response.status_code}"
    assert second_payload == first_payload, "Replay response must match first response exactly"

    fetched = await _wait_events_by_request_keys(
        api_client,
        api_base_url,
        request_keys=[request_key],
        expected_at_least=1,
    )
    assert fetched["count"] == 1, f"Idempotent replay must keep exactly one stored event, got payload={fetched}"
    assert len(fetched["events"]) == 1, f"Expected one event in payload.events, got payload={fetched}"
    stored = fetched["events"][0]
    assert event_record_matches_input(stored, event.as_json()), (
        f"Stored event must match original input body: stored={stored}, input={event.as_json()}"
    )


async def test_validation_error_does_not_create_extra_data_in_by_request_keys(
    api_client,
    api_base_url,
    event_factory,
):
    event = event_factory.next_event(payload={"kind": "validation-check", "v": 1}).as_json()
    event["event_id"] = "not-a-uuid"
    headers = event_factory.headers()
    invalid_request_key = headers["X-Request-Key"]

    response = await api_client.post(f"{api_base_url}/events", headers=headers, json=event)
    payload = ensure_json(response)
    assert response.status_code == 400, f"Expected 400 for validation error, got {response.status_code}, body={payload}"

    fetched = await _wait_events_by_request_keys(
        api_client,
        api_base_url,
        request_keys=[invalid_request_key],
        expected_at_least=0,
    )
    assert fetched["count"] == 0, (
        f"Validation failure must not create stored event for request_key={invalid_request_key}, payload={fetched}"
    )
    assert fetched["events"] == [], (
        f"Validation failure must return no events for request_key={invalid_request_key}, payload={fetched}"
    )


async def test_rate_limit_does_not_create_extra_data_in_by_request_keys(
    api_client,
    api_base_url,
    event_factory,
):
    client_id = event_factory.client_id
    success_request_keys: list[str] = []
    first_429_key = None
    first_429_response = None

    for i in range(11):
        headers = event_factory.headers(client_id=client_id)
        request_key = headers["X-Request-Key"]
        event = event_factory.next_event(payload={"kind": "rate-check", "index": i})

        response = await api_client.post(f"{api_base_url}/events", headers=headers, json=event.as_json())
        if response.status_code == 429:
            if first_429_key is None:
                first_429_key = request_key
                first_429_response = response
        else:
            success_request_keys.append(request_key)

    assert first_429_response is not None, "Expected at least one 429 when sending 11 requests for one client"
    first_429_payload = ensure_json(first_429_response)
    assert first_429_payload.get("error") == "too_many_requests", (
        f"Expected error=too_many_requests for 429 response, got {first_429_payload}"
    )

    fetched_success = await _wait_events_by_request_keys(
        api_client,
        api_base_url,
        request_keys=success_request_keys,
        expected_at_least=len(success_request_keys),
    )
    assert fetched_success["count"] == len(success_request_keys), (
        "Rate-limited requests must not be saved as extra events. "
        f"Expected count={len(success_request_keys)}, got payload={fetched_success}"
    )

    assert first_429_key is not None
    fetched_blocked = await _wait_events_by_request_keys(
        api_client,
        api_base_url,
        request_keys=[first_429_key],
        expected_at_least=0,
    )
    assert fetched_blocked["count"] == 0, (
        f"Rate-limited request_key must not be stored. blocked_key={first_429_key}, payload={fetched_blocked}"
    )

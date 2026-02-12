from __future__ import annotations

import copy

import pytest

from .helpers import (
    ensure_json,
    error_mentions_reused_key,
    has_any_validation_error,
    is_rfc3339,
    make_oversized_payload,
    post_event,
)

pytestmark = pytest.mark.asyncio


async def test_post_events_success_returns_201_and_contract(
    api_client,
    api_base_url,
    event_factory,
):
    event = event_factory.next_event()
    headers = event_factory.headers()

    response, payload = await post_event(api_client, api_base_url, headers, event.as_json())

    assert response.status_code == 201, f"Expected 201, got {response.status_code} with body={payload}"

    required_fields = {"status", "request_key", "client_id", "event_id", "stored_at"}
    assert required_fields.issubset(payload.keys()), (
        f"Response must contain {required_fields}, got keys={set(payload.keys())}"
    )

    assert payload["request_key"] == headers["X-Request-Key"], "request_key mismatch"
    assert payload["client_id"] == headers["X-Client-Id"], "client_id mismatch"
    assert payload["event_id"] == event.event_id, "event_id mismatch"
    assert is_rfc3339(payload["stored_at"]), f"stored_at must be RFC3339, got {payload['stored_at']!r}"


async def test_post_events_idempotent_replay_same_body_returns_200_with_same_response(
    api_client,
    api_base_url,
    event_factory,
):
    event = event_factory.next_event()
    headers = event_factory.headers()

    first_response, first_payload = await post_event(api_client, api_base_url, headers, event.as_json())
    second_response, second_payload = await post_event(api_client, api_base_url, headers, event.as_json())

    assert first_response.status_code == 201, f"First call must create resource, got {first_response.status_code}"
    assert second_response.status_code == 200, (
        f"Replay with same key/body must return 200, got {second_response.status_code}"
    )
    assert second_payload == first_payload, (
        "Replay response must match first response exactly (including stored_at)."
    )


async def test_post_events_same_key_different_body_returns_4xx_not_429(
    api_client,
    api_base_url,
    event_factory,
):
    original_event = event_factory.next_event(payload={"v": 1})
    headers = event_factory.headers()

    first_response, first_payload = await post_event(api_client, api_base_url, headers, original_event.as_json())
    assert first_response.status_code == 201, f"Setup request failed: status={first_response.status_code}, body={first_payload}"

    modified_event = copy.deepcopy(original_event.as_json())
    modified_event["payload"] = {"v": 2}

    second_response = await api_client.post(f"{api_base_url}/events", headers=headers, json=modified_event)
    second_payload = ensure_json(second_response)

    assert 400 <= second_response.status_code < 500, (
        f"Expected 4xx for key reuse with different body, got {second_response.status_code}"
    )
    assert second_response.status_code != 429, "Expected non-429 for key-reuse conflict"
    assert error_mentions_reused_key(second_payload), (
        f"Error payload should indicate key reuse conflict, got {second_payload}"
    )


@pytest.mark.parametrize(
    "case_name,build_request",
    [
        (
            "missing_x_client_id",
            lambda factory, max_payload: (
                {"X-Request-Key": factory.next_request_key()},
                factory.next_event().as_json(),
            ),
        ),
        (
            "missing_x_request_key",
            lambda factory, max_payload: (
                {"X-Client-Id": factory.client_id},
                factory.next_event().as_json(),
            ),
        ),
        (
            "invalid_event_id_uuid",
            lambda factory, max_payload: (
                factory.headers(),
                {
                    **factory.next_event().as_json(),
                    "event_id": "not-a-uuid",
                },
            ),
        ),
        (
            "invalid_type",
            lambda factory, max_payload: (
                factory.headers(),
                {
                    **factory.next_event().as_json(),
                    "type": "",
                },
            ),
        ),
        (
            "invalid_occurred_at",
            lambda factory, max_payload: (
                factory.headers(),
                {
                    **factory.next_event().as_json(),
                    "occurred_at": "not-rfc3339",
                },
            ),
        ),
        (
            "payload_too_large",
            lambda factory, max_payload: (
                factory.headers(),
                {
                    **factory.next_event(payload=make_oversized_payload(max_payload)).as_json(),
                },
            ),
        ),
    ],
)
async def test_post_events_validation_errors_return_400(
    api_client,
    api_base_url,
    event_factory,
    max_payload_bytes,
    case_name,
    build_request,
):
    headers, body = build_request(event_factory, max_payload_bytes)

    response = await api_client.post(f"{api_base_url}/events", headers=headers, json=body)
    payload = ensure_json(response)

    assert response.status_code == 400, (
        f"Case={case_name}: expected 400, got {response.status_code}, body={payload}"
    )
    assert has_any_validation_error(payload), (
        f"Case={case_name}: response must include validation details, got {payload}"
    )

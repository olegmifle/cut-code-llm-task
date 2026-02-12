from __future__ import annotations

import json
import math
import os
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx


FIXED_SEED = 20260208


@dataclass(frozen=True)
class EventRequest:
    event_id: str
    type: str
    occurred_at: str
    payload: dict[str, Any]

    def as_json(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "type": self.type,
            "occurred_at": self.occurred_at,
            "payload": self.payload,
        }


class EventFactory:
    def __init__(self, namespace: str, seed: int = FIXED_SEED) -> None:
        self.namespace = namespace
        self.seed = seed
        self._idx = 0
        self._client_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"client:{seed}:{namespace}"))
        self._base_dt = datetime(2025, 1, 1, tzinfo=UTC)

    @property
    def client_id(self) -> str:
        return self._client_id

    def next_request_key(self) -> str:
        self._idx += 1
        return str(uuid.uuid5(uuid.NAMESPACE_DNS, f"request:{self.seed}:{self.namespace}:{self._idx}"))

    def next_event(self, payload: dict[str, Any] | None = None) -> EventRequest:
        self._idx += 1
        event_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"event:{self.seed}:{self.namespace}:{self._idx}"))
        occurred_at = to_rfc3339(self._base_dt + timedelta(seconds=self._idx))
        return EventRequest(
            event_id=event_id,
            type="user.action",
            occurred_at=occurred_at,
            payload=payload if payload is not None else {"source": "acceptance", "index": self._idx},
        )

    def headers(self, request_key: str | None = None, client_id: str | None = None) -> dict[str, str]:
        return {
            "X-Client-Id": client_id or self.client_id,
            "X-Request-Key": request_key or self.next_request_key(),
        }


def to_rfc3339(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def is_rfc3339(value: str) -> bool:
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


async def post_event(
    client: httpx.AsyncClient,
    api_base_url: str,
    headers: dict[str, str],
    body: dict[str, Any],
) -> tuple[httpx.Response, dict[str, Any]]:
    response = await client.post(f"{api_base_url}/events", headers=headers, json=body)
    data = ensure_json(response)
    return response, data


async def post_events_by_request_keys(
    client: httpx.AsyncClient,
    api_base_url: str,
    request_keys: list[str],
    headers: dict[str, str] | None = None,
) -> tuple[httpx.Response, dict[str, Any]]:
    response = await client.post(
        f"{api_base_url}/events/by-request-keys",
        headers=headers,
        json={"request_keys": request_keys},
    )
    data = ensure_json(response)
    return response, data


def ensure_json(response: httpx.Response) -> dict[str, Any]:
    content_type = response.headers.get("content-type", "")
    assert "application/json" in content_type.lower(), (
        f"Expected JSON response, got Content-Type={content_type!r}, status={response.status_code}"
    )
    parsed = response.json()
    assert isinstance(parsed, dict), f"Expected JSON object, got {type(parsed).__name__}"
    return parsed


def error_mentions_reused_key(payload: dict[str, Any]) -> bool:
    flat = json.dumps(payload, ensure_ascii=True).lower()
    hints = ("idempot", "duplicate", "already", "reused", "request_key", "request key", "conflict")
    return any(h in flat for h in hints)


def percentile_ms(samples_ms: list[float], p: float) -> float:
    assert samples_ms, "Latency samples list is empty"
    ordered = sorted(samples_ms)
    rank = int(math.ceil((p / 100.0) * len(ordered))) - 1
    rank = max(0, min(rank, len(ordered) - 1))
    return ordered[rank]


def make_oversized_payload(max_payload_bytes: int) -> dict[str, Any]:
    blob_size = max_payload_bytes + 1
    return {"blob": "x" * blob_size}


def has_any_validation_error(payload: dict[str, Any]) -> bool:
    if "errors" in payload and payload["errors"]:
        return True
    if "error" in payload:
        return True
    if "message" in payload:
        return True
    return False


def normalize_json_value(value: Any) -> Any:
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def event_record_matches_input(event_record: dict[str, Any], request_body: dict[str, Any]) -> bool:
    # Main expected format: raw payload stored as a JSON object/string under raw_event.
    if "raw_event" in event_record:
        return normalize_json_value(event_record["raw_event"]) == request_body

    # Fallback for flattened contracts.
    keys = ("event_id", "type", "occurred_at", "payload")
    if all(k in event_record for k in keys):
        return {k: event_record[k] for k in keys} == request_body

    # Fallback for nested contracts.
    nested = event_record.get("event")
    if isinstance(nested, dict):
        return all(nested.get(k) == request_body.get(k) for k in keys)

    return False


def get_env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be int, got {raw!r}") from exc

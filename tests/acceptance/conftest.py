from __future__ import annotations

import hashlib
import os
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

from .helpers import FIXED_SEED, EventFactory, get_env_int


def _load_dotenv(path: Path) -> None:
    if not path.exists():
        return

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip("'").strip('"')
        os.environ.setdefault(key, value)


_load_dotenv(Path(__file__).resolve().parents[2] / ".env")


@pytest.fixture(scope="session")
def api_base_url() -> str:
    return os.getenv("EVENT_API_BASE_URL", os.getenv("API_BASE_URL", "http://localhost:8000")).rstrip("/")


@pytest.fixture(scope="session")
def api_timeout_seconds() -> float:
    return float(os.getenv("API_TIMEOUT_SECONDS", "10"))


@pytest.fixture(scope="session")
def perf_p95_ms() -> int:
    return get_env_int("PERF_P95_MS", 250)


@pytest.fixture(scope="session")
def max_payload_bytes() -> int:
    return get_env_int("MAX_PAYLOAD_BYTES", 8 * 1024)


@pytest_asyncio.fixture
async def api_client(api_timeout_seconds: float) -> httpx.AsyncClient:
    async with httpx.AsyncClient(timeout=api_timeout_seconds) as client:
        yield client


@pytest.fixture
def test_namespace(request: pytest.FixtureRequest) -> str:
    digest = hashlib.sha1(request.node.nodeid.encode("utf-8")).hexdigest()[:12]
    return f"test-{digest}"


@pytest.fixture
def event_factory(test_namespace: str) -> EventFactory:
    return EventFactory(namespace=test_namespace, seed=FIXED_SEED)

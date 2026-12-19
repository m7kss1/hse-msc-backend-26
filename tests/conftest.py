from collections.abc import AsyncIterator, Iterator
from uuid import uuid4

import pytest
import pytest_asyncio
from fastapi import FastAPI
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY

from moderation.app import create_app, lifespan
from moderation.models.domain import Listing


def sample(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


@pytest.fixture(autouse=True)
def test_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODEL_DELAY_MIN_S", "0")
    monkeypatch.setenv("MODEL_DELAY_MAX_S", "0")
    monkeypatch.setenv("MODEL_FAILURE_RATE", "0")
    monkeypatch.setenv("REDIS_PREFIX", f"moderation-test-{uuid4().hex}")


@pytest.fixture
def app() -> FastAPI:
    return create_app()


@pytest.fixture
def client(app: FastAPI) -> Iterator[TestClient]:
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client


@pytest_asyncio.fixture
async def async_client(app: FastAPI) -> AsyncIterator[AsyncClient]:
    async with (
        lifespan(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        yield client


@pytest.fixture
def payload() -> dict[str, object]:
    return {
        "seller_id": 42,
        "is_verified_seller": False,
        "item_id": 101,
        "name": "Велосипед",
        "description": "Городской велосипед в хорошем состоянии.",
        "category": 3,
        "images_qty": 0,
    }


@pytest.fixture
def listing() -> Listing:
    return Listing(
        seller_id=42,
        is_verified_seller=False,
        item_id=101,
        name="Велосипед",
        description="Городской велосипед в хорошем состоянии.",
        category=3,
        images_qty=0,
    )

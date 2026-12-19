import asyncio
from collections.abc import AsyncIterator
from unittest.mock import patch

import pytest
import pytest_asyncio
from asyncpg import Connection
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from moderation.app import lifespan
from moderation.database import acquire
from moderation.domain.models import Listing
from moderation.repositories.cache import PredictionCache
from moderation.services.moderation import ModerationService
from tests.conftest import sample

pytestmark = [pytest.mark.asyncio, pytest.mark.integration]


async def test_redis_errors_fall_back_to_postgres(
    async_client: AsyncClient, stored_listing: Listing
) -> None:
    before = sample("cache_requests_total", result="error")
    with (
        patch.object(Redis, "get", side_effect=RedisConnectionError("down")),
        patch.object(Redis, "set", side_effect=RedisConnectionError("down")),
    ):
        response = await async_client.get(
            "/simple_predict", params={"item_id": stored_listing.item_id}
        )
    assert response.status_code == 200
    assert response.json() is True
    assert sample("cache_requests_total", result="error") - before == 2


async def test_unreachable_redis_is_fast(
    stored_listing: Listing, monkeypatch: pytest.MonkeyPatch, app: FastAPI
) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://10.255.255.1:6379/0")
    monkeypatch.setenv("REDIS_TIMEOUT_S", "0.1")
    async with (
        lifespan(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        async with asyncio.timeout(1.5):
            response = await client.get(
                "/simple_predict", params={"item_id": stored_listing.item_id}
            )
    assert response.status_code == 200


async def test_cache_hit_and_miss(async_client: AsyncClient, stored_listing: Listing) -> None:
    params = {"item_id": stored_listing.item_id}
    hits = sample("cache_requests_total", result="hit")
    misses = sample("cache_requests_total", result="miss")
    for _ in range(2):
        assert (await async_client.get("/simple_predict", params=params)).status_code == 200
    assert sample("cache_requests_total", result="miss") - misses == 1
    assert sample("cache_requests_total", result="hit") - hits == 1


async def test_simple_predict_model_timeout(
    async_client: AsyncClient, stored_listing: Listing, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MODEL_DELAY_MIN_S", "1")
    monkeypatch.setenv("MODEL_DELAY_MAX_S", "1")
    monkeypatch.setenv("MODEL_TIMEOUT_S", "0.05")
    before = sample("model_predictions_total", result="timeout")
    response = await async_client.get("/simple_predict", params={"item_id": stored_listing.item_id})
    assert response.status_code == 503
    assert response.json()["code"] == "model_timeout"
    assert sample("model_predictions_total", result="timeout") - before == 1


@pytest_asyncio.fixture
async def small_pool(monkeypatch: pytest.MonkeyPatch, app: FastAPI) -> AsyncIterator[AsyncClient]:
    monkeypatch.setenv("DB_POOL_MAX_SIZE", "1")
    monkeypatch.setenv("DB_ACQUIRE_TIMEOUT_S", "0.05")
    async with (
        lifespan(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        yield client


async def test_exhausted_pool_returns_503(small_pool: AsyncClient, stored_listing: Listing) -> None:
    async with acquire():
        async with asyncio.timeout(1):
            response = await small_pool.get(
                "/simple_predict", params={"item_id": stored_listing.item_id}
            )
    assert response.status_code == 503
    assert response.json()["code"] == "database_unavailable"
    response = await small_pool.get("/simple_predict", params={"item_id": stored_listing.item_id})
    assert response.status_code == 200


async def test_connection_is_free_while_model_thinks(
    small_pool: AsyncClient, stored_listing: Listing
) -> None:
    async def predict(self: ModerationService, listing: Listing) -> bool:
        async with acquire() as db:
            return bool(await db.fetchval("SELECT TRUE"))

    with patch.object(ModerationService, "predict", predict):
        response = await small_pool.get(
            "/simple_predict", params={"item_id": stored_listing.item_id}
        )
    assert response.status_code == 200


async def test_item_closed_while_model_thinks(
    async_client: AsyncClient, stored_listing: Listing, db_connection: Connection
) -> None:
    async def predict(self: ModerationService, listing: Listing) -> bool:
        await db_connection.execute(
            "UPDATE items SET is_closed = TRUE WHERE id = $1", listing.item_id
        )
        return True

    with patch.object(ModerationService, "predict", predict):
        response = await async_client.get(
            "/simple_predict", params={"item_id": stored_listing.item_id}
        )
    assert response.status_code == 404
    cache = PredictionCache()
    assert await cache.get(cache.key("item", stored_listing.item_id)) is None

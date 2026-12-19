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
from moderation.container import Container
from moderation.models.domain import Listing
from moderation.repositories.advertisements import AdvertisementRepository
from moderation.services.moderation import ModerationModel
from tests.conftest import sample

pytestmark = [pytest.mark.asyncio, pytest.mark.integration]


def container(app: FastAPI) -> Container:
    value = app.state.container
    assert isinstance(value, Container)
    return value


@pytest.mark.parametrize(
    ("is_verified_seller", "images_qty", "expected"),
    [(False, 0, True), (False, 1, False), (True, 0, False)],
)
async def test_simple_predict_reads_postgres(
    async_client: AsyncClient, stored_listing: Listing, expected: bool
) -> None:
    response = await async_client.get("/simple_predict", params={"item_id": stored_listing.item_id})
    assert response.status_code == 200
    assert response.text == str(expected).lower()


async def test_missing_item(
    async_client: AsyncClient, db_connection: Connection, stored_listing: Listing
) -> None:
    await db_connection.execute("DELETE FROM advertisements WHERE id = $1", stored_listing.item_id)
    response = await async_client.get("/simple_predict", params={"item_id": stored_listing.item_id})
    assert response.status_code == 404
    assert response.json()["code"] == "item_not_found"


async def test_cache_miss_then_hit(
    app: FastAPI, async_client: AsyncClient, stored_listing: Listing
) -> None:
    params = {"item_id": stored_listing.item_id}
    hits = sample("cache_requests_total", result="hit")
    misses = sample("cache_requests_total", result="miss")
    model_calls = sample("model_prediction_duration_seconds_count")
    for _ in range(3):
        assert (await async_client.get("/simple_predict", params=params)).json() is True
    assert sample("cache_requests_total", result="miss") - misses == 1
    assert sample("cache_requests_total", result="hit") - hits == 2
    assert sample("model_prediction_duration_seconds_count") - model_calls == 1
    cache = container(app).cache
    assert await cache.get_prediction(stored_listing.item_id) is True


async def test_close_invalidates_cache(
    app: FastAPI, async_client: AsyncClient, stored_listing: Listing
) -> None:
    params = {"item_id": stored_listing.item_id}
    assert (await async_client.get("/simple_predict", params=params)).status_code == 200
    task_id = (await async_client.post("/async_predict", json=params)).json()["task_id"]
    assert (await async_client.get(f"/moderation_result/{task_id}")).status_code == 200
    cache = container(app).cache
    assert await cache.get_task(task_id) is not None
    assert (await async_client.post("/close", params=params)).status_code == 204
    assert await cache.get_prediction(stored_listing.item_id) is None
    assert await cache.get_task(task_id) is None
    assert (await async_client.get("/simple_predict", params=params)).status_code == 404
    assert (await async_client.get(f"/moderation_result/{task_id}")).status_code == 404
    assert (await async_client.post("/async_predict", json=params)).status_code == 404
    assert (await async_client.post("/close", params=params)).status_code == 204
    assert (await async_client.post("/close", params={"item_id": 2147483647})).status_code == 404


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
    assert sample("cache_requests_total", result="error") - before == 2


async def test_item_closed_while_model_thinks(
    app: FastAPI, async_client: AsyncClient, stored_listing: Listing, db_connection: Connection
) -> None:
    async def predict(self: ModerationModel, listing: Listing) -> bool:
        await db_connection.execute(
            "UPDATE advertisements SET is_closed = TRUE WHERE id = $1", listing.item_id
        )
        return True

    with patch.object(ModerationModel, "predict", predict):
        response = await async_client.get(
            "/simple_predict", params={"item_id": stored_listing.item_id}
        )
    assert response.status_code == 404
    assert await container(app).cache.get_prediction(stored_listing.item_id) is None


@pytest_asyncio.fixture
async def configured(
    app: FastAPI, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> AsyncIterator[AsyncClient]:
    for key, value in request.param.items():
        monkeypatch.setenv(key, value)
    async with (
        lifespan(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        yield client


@pytest.mark.parametrize(
    "configured",
    [{"MODEL_DELAY_MIN_S": "1", "MODEL_DELAY_MAX_S": "1", "MODEL_TIMEOUT_S": "0.05"}],
    indirect=True,
)
async def test_model_timeout(configured: AsyncClient, stored_listing: Listing) -> None:
    before = sample("model_predictions_total", result="timeout")
    async with asyncio.timeout(0.5):
        response = await configured.get(
            "/simple_predict", params={"item_id": stored_listing.item_id}
        )
    assert response.status_code == 503
    assert response.json()["code"] == "model_timeout"
    assert sample("model_predictions_total", result="timeout") - before == 1


@pytest.mark.parametrize(
    "configured",
    [
        {
            "MODEL_DELAY_MIN_S": "0.3",
            "MODEL_DELAY_MAX_S": "0.3",
            "MODEL_MAX_CONCURRENCY": "1",
            "MODEL_QUEUE_TIMEOUT_S": "0.05",
            "MODEL_RETRY_AFTER_S": "2",
        }
    ],
    indirect=True,
)
async def test_bulkhead_rejects_with_retry_after(
    configured: AsyncClient, stored_listing: Listing, db_connection: Connection, seller_id: int
) -> None:
    other = await AdvertisementRepository(db_connection).create(
        seller_id=seller_id, name="n", description="d", category=1, images_qty=1
    )
    rejected = sample("model_rejected_total")
    first, second = await asyncio.gather(
        configured.get("/simple_predict", params={"item_id": stored_listing.item_id}),
        configured.get("/simple_predict", params={"item_id": other}),
    )
    codes = sorted([first.status_code, second.status_code])
    assert codes == [200, 503]
    rejected_response = first if first.status_code == 503 else second
    assert rejected_response.headers["Retry-After"] == "2"
    assert rejected_response.json()["code"] == "model_overloaded"
    assert sample("model_rejected_total") - rejected == 1


@pytest.mark.parametrize(
    "configured", [{"DB_POOL_MAX_SIZE": "1", "DB_ACQUIRE_TIMEOUT_S": "0.05"}], indirect=True
)
async def test_exhausted_pool_returns_503(
    app: FastAPI, configured: AsyncClient, stored_listing: Listing
) -> None:
    params = {"item_id": stored_listing.item_id}
    async with container(app).postgres.connection(), asyncio.timeout(1):
        response = await configured.get("/simple_predict", params=params)
    assert response.status_code == 503
    assert response.json()["code"] == "database_unavailable"
    assert (await configured.get("/simple_predict", params=params)).status_code == 200


@pytest.mark.parametrize(
    "configured", [{"DB_POOL_MAX_SIZE": "1", "DB_ACQUIRE_TIMEOUT_S": "0.05"}], indirect=True
)
async def test_connection_is_free_while_model_thinks(
    app: FastAPI, configured: AsyncClient, stored_listing: Listing
) -> None:
    postgres = container(app).postgres

    async def predict(self: ModerationModel, listing: Listing) -> bool:
        await postgres.ping()
        return True

    with patch.object(ModerationModel, "predict", predict):
        response = await configured.get(
            "/simple_predict", params={"item_id": stored_listing.item_id}
        )
    assert response.status_code == 200


async def test_ready_with_real_dependencies(async_client: AsyncClient) -> None:
    response = await async_client.get("/health/ready")
    assert response.json() == {"status": "ok", "checks": {"postgres": "ok", "redis": "ok"}}

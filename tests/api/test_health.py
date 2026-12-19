from contextlib import ExitStack
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from httpx import AsyncClient
from redis.exceptions import ConnectionError as RedisConnectionError

from moderation.database import DatabaseUnavailableError
from moderation.repositories.cache import PredictionCache


def test_live_does_not_touch_dependencies(client: TestClient) -> None:
    with (
        patch("moderation.api.system.acquire", side_effect=DatabaseUnavailableError),
        patch.object(PredictionCache, "ping", side_effect=RedisConnectionError),
    ):
        response = client.get("/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "checks": {}}


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("postgres", "redis", "code", "status"),
    [
        (True, True, 200, "ok"),
        (True, False, 200, "degraded"),
        (False, True, 503, "unavailable"),
        (False, False, 503, "unavailable"),
    ],
)
async def test_ready(
    async_client: AsyncClient, postgres: bool, redis: bool, code: int, status: str
) -> None:
    with ExitStack() as stack:
        if not postgres:
            stack.enter_context(
                patch("moderation.api.system.acquire", side_effect=DatabaseUnavailableError)
            )
        if not redis:
            stack.enter_context(
                patch.object(PredictionCache, "ping", side_effect=RedisConnectionError)
            )
        response = await async_client.get("/health/ready")
    assert response.status_code == code
    assert response.json() == {
        "status": status,
        "checks": {
            "postgres": "ok" if postgres else "unavailable",
            "redis": "ok" if redis else "unavailable",
        },
    }

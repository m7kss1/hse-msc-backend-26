from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError as RedisConnectionError

from moderation.clients.postgres.client import DatabaseUnavailableError, PostgresClient
from moderation.clients.redis.client import RedisClient


def test_live_does_not_touch_dependencies(client: TestClient) -> None:
    with (
        patch.object(PostgresClient, "ping", side_effect=DatabaseUnavailableError),
        patch.object(RedisClient, "ping", side_effect=RedisConnectionError),
    ):
        response = client.get("/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "checks": {}}


@pytest.mark.parametrize(
    ("postgres", "redis", "code", "status"),
    [
        (True, True, 200, "ok"),
        (True, False, 200, "degraded"),
        (False, True, 503, "unavailable"),
        (False, False, 503, "unavailable"),
    ],
)
def test_ready(client: TestClient, postgres: bool, redis: bool, code: int, status: str) -> None:
    with (
        patch.object(
            PostgresClient, "ping", AsyncMock(side_effect=None if postgres else OSError("down"))
        ),
        patch.object(
            RedisClient,
            "ping",
            AsyncMock(side_effect=None if redis else RedisConnectionError("down")),
        ),
    ):
        response = client.get("/health/ready")
    assert response.status_code == code
    assert response.json() == {
        "status": status,
        "checks": {
            "postgres": "ok" if postgres else "unavailable",
            "redis": "ok" if redis else "unavailable",
        },
    }

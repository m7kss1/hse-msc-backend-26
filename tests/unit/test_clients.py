import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from moderation.clients.kafka.client import (
    create_consumer,
    create_producer,
    trace_from_headers,
    trace_headers,
)
from moderation.clients.postgres.client import DatabaseUnavailableError, PostgresClient
from moderation.clients.redis.client import RedisClient
from moderation.settings import Settings

pytestmark = pytest.mark.asyncio


async def test_postgres_requires_open_pool() -> None:
    client = PostgresClient(Settings())
    await client.close()
    with pytest.raises(RuntimeError):
        async with client.connection():
            pass


@pytest.mark.parametrize("error", [TimeoutError(), ConnectionRefusedError("refused")])
async def test_postgres_acquire_errors(error: Exception) -> None:
    client = PostgresClient(Settings())
    pool = MagicMock()
    pool.acquire = AsyncMock(side_effect=error)
    pool.close = AsyncMock()
    with patch("asyncpg.create_pool", AsyncMock(return_value=pool)):
        await client.open()
    with pytest.raises(DatabaseUnavailableError):
        async with client.transaction():
            pass
    await client.close()
    pool.close.assert_awaited_once()


async def test_postgres_releases_connection() -> None:
    client = PostgresClient(Settings())
    pool = MagicMock()
    connection = MagicMock()
    connection.fetchval = AsyncMock(return_value=1)
    pool.acquire = AsyncMock(return_value=connection)
    pool.release = AsyncMock()
    with patch("asyncpg.create_pool", AsyncMock(return_value=pool)):
        await client.open()
    await client.ping()
    pool.release.assert_awaited_once_with(connection)


async def test_redis_client() -> None:
    client = RedisClient(Settings(redis_timeout_s=0.1))
    kwargs = client.redis.connection_pool.connection_kwargs
    assert kwargs["socket_timeout"] == kwargs["socket_connect_timeout"] == 0.1
    assert kwargs["retry"].get_retries() == 0
    with patch.object(client.redis, "ping", AsyncMock(return_value=True)) as ping:
        await client.ping()
    ping.assert_awaited_once()
    await client.close()


async def test_kafka_clients() -> None:
    settings = Settings(kafka_brokers="broker:9092", kafka_group_id="group")
    producer = create_producer(settings)
    consumer = create_consumer(settings)
    assert isinstance(producer, AIOKafkaProducer)
    assert isinstance(consumer, AIOKafkaConsumer)
    assert consumer._group_id == "group"
    await asyncio.sleep(0)


async def test_trace_headers() -> None:
    assert trace_headers(None) == []
    headers = trace_headers("trace-1")
    assert headers == [("trace_id", b"trace-1")]
    assert trace_from_headers([("other", b"x"), *headers]) == "trace-1"
    assert trace_from_headers(None) is None
    assert trace_from_headers([("other", b"x")]) is None


async def test_settings_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODEL_TIMEOUT_S", "1.5")
    monkeypatch.setenv("MODEL_MAX_CONCURRENCY", "7")
    monkeypatch.setenv("REQUEST_TOPIC", "requests")
    settings = Settings.from_env()
    assert settings.model_timeout_s == 1.5
    assert settings.model_max_concurrency == 7
    assert settings.dlq_topic == "requests.dlq"
    assert Settings().model_delay_max_s == 6

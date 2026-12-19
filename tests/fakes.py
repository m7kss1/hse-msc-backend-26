from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import cast
from unittest.mock import AsyncMock, MagicMock

from asyncpg import Connection

from moderation.clients.postgres.client import PostgresClient


class FakePostgres:
    def __init__(self) -> None:
        self.conn = MagicMock()
        self.connections = 0
        self.transactions = 0
        self.ping = AsyncMock()

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Connection]:
        self.connections += 1
        yield cast(Connection, self.conn)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[Connection]:
        self.transactions += 1
        yield cast(Connection, self.conn)


def fake_postgres() -> tuple[FakePostgres, PostgresClient]:
    fake = FakePostgres()
    return fake, cast(PostgresClient, fake)


def kafka_record(
    value: bytes | None,
    *,
    headers: list[tuple[str, bytes]] | None = None,
    partition: int = 1,
    offset: int = 8,
) -> MagicMock:
    return MagicMock(
        topic="moderation.requests",
        key=b"7",
        value=value,
        partition=partition,
        offset=offset,
        headers=headers or [],
    )

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import cast

import asyncpg

from moderation.observability.metrics import DB_POOL_ACQUIRE, DB_POOL_CONNECTIONS
from moderation.settings import Settings


class DatabaseUnavailableError(Exception):
    pass


@asynccontextmanager
async def connect(url: str) -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(url)
    try:
        yield connection
    finally:
        await connection.close()


class PostgresClient:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._pool: asyncpg.Pool | None = None

    async def open(self) -> None:
        pool = await asyncpg.create_pool(
            self._settings.database_url, min_size=0, max_size=self._settings.db_pool_max_size
        )
        self._pool = pool
        DB_POOL_CONNECTIONS.labels("max").set(self._settings.db_pool_max_size)
        DB_POOL_CONNECTIONS.labels("open").set_function(pool.get_size)
        DB_POOL_CONNECTIONS.labels("idle").set_function(pool.get_idle_size)

    async def close(self) -> None:
        pool, self._pool = self._pool, None
        if pool is not None:
            await pool.close()

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[asyncpg.Connection]:
        if self._pool is None:
            raise RuntimeError("Пул соединений не открыт")
        pool = self._pool
        try:
            with DB_POOL_ACQUIRE.time():
                connection = await pool.acquire(timeout=self._settings.db_acquire_timeout_s)
        except (
            TimeoutError,
            OSError,
            asyncpg.PostgresConnectionError,
            asyncpg.CannotConnectNowError,
            asyncpg.TooManyConnectionsError,
        ) as exc:
            raise DatabaseUnavailableError(str(exc) or type(exc).__name__) from exc
        try:
            yield cast(asyncpg.Connection, connection)
        finally:
            await pool.release(connection)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[asyncpg.Connection]:
        async with self.connection() as connection, connection.transaction():
            yield connection

    async def ping(self) -> None:
        async with self.connection() as connection:
            await connection.fetchval("SELECT 1")

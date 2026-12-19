from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import cast

import asyncpg

from moderation.metrics import DB_POOL_ACQUIRE, DB_POOL_CONNECTIONS
from moderation.settings import get_settings


class DatabaseUnavailableError(Exception):
    pass


class _State:
    pool: asyncpg.Pool | None = None


@asynccontextmanager
async def connect() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(get_settings().database_url)
    try:
        yield connection
    finally:
        await connection.close()


async def open_pool() -> None:
    settings = get_settings()
    pool = await asyncpg.create_pool(
        settings.database_url, min_size=0, max_size=settings.db_pool_max_size
    )
    _State.pool = pool
    DB_POOL_CONNECTIONS.labels("max").set(settings.db_pool_max_size)
    DB_POOL_CONNECTIONS.labels("open").set_function(pool.get_size)
    DB_POOL_CONNECTIONS.labels("idle").set_function(pool.get_idle_size)


async def close_pool() -> None:
    pool, _State.pool = _State.pool, None
    if pool is not None:
        await pool.close()


@asynccontextmanager
async def acquire() -> AsyncIterator[asyncpg.Connection]:
    if _State.pool is None:
        raise RuntimeError("Пул соединений не открыт")
    pool = _State.pool
    try:
        with DB_POOL_ACQUIRE.time():
            connection = await pool.acquire(timeout=get_settings().db_acquire_timeout_s)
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

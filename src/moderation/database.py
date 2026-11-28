from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from os import getenv

import asyncpg

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


@asynccontextmanager
async def connect() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(getenv("DATABASE_URL", DEFAULT_DATABASE_URL))
    try:
        yield connection
    finally:
        await connection.close()

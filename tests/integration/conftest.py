from collections.abc import AsyncIterator
from dataclasses import replace
from os import getenv
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from uuid import uuid4

import pytest
import pytest_asyncio
from asyncpg import Connection

from moderation.clients.postgres.client import connect
from moderation.models.domain import Listing
from moderation.repositories.advertisements import AdvertisementRepository
from moderation.repositories.users import UserRepository
from moderation.settings import DEFAULT_DATABASE_URL

MIGRATIONS = sorted(Path("db/migrations").glob("*.sql"))


@pytest_asyncio.fixture(autouse=True)
async def isolated_schema(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    schema = f"test_{uuid4().hex}"
    url = urlsplit(getenv("DATABASE_URL", DEFAULT_DATABASE_URL))
    query = dict(parse_qsl(url.query), search_path=schema)
    async with connect(urlunsplit(url._replace(query=""))) as db:
        await db.execute(f"CREATE SCHEMA {schema}")
        try:
            await db.execute(f"SET search_path TO {schema}")
            for migration in MIGRATIONS:
                await db.execute(migration.read_text())
            database_url = urlunsplit(url._replace(query=urlencode(query)))
            monkeypatch.setenv("DATABASE_URL", database_url)
            yield database_url
        finally:
            await db.execute(f"DROP SCHEMA {schema} CASCADE")


@pytest_asyncio.fixture
async def db_connection(isolated_schema: str) -> AsyncIterator[Connection]:
    async with connect(isolated_schema) as connection:
        yield connection


@pytest.fixture
def is_verified_seller() -> bool:
    return False


@pytest.fixture
def images_qty() -> int:
    return 0


@pytest_asyncio.fixture
async def seller_id(db_connection: Connection, is_verified_seller: bool) -> int:
    return await UserRepository(db_connection).create(
        first_name="Иван", last_name="Петров", is_verified=is_verified_seller, violations_qty=2
    )


@pytest_asyncio.fixture
async def stored_listing(
    db_connection: Connection,
    seller_id: int,
    listing: Listing,
    is_verified_seller: bool,
    images_qty: int,
) -> Listing:
    item_id = await AdvertisementRepository(db_connection).create(
        seller_id=seller_id,
        name=listing.name,
        description=listing.description,
        category=listing.category,
        images_qty=images_qty,
    )
    return replace(
        listing,
        seller_id=seller_id,
        item_id=item_id,
        is_verified_seller=is_verified_seller,
        images_qty=images_qty,
    )

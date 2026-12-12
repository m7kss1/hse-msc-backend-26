from collections.abc import AsyncIterator, Iterator
from dataclasses import replace
from uuid import uuid4

import pytest
import pytest_asyncio
from asyncpg import Connection
from fastapi import FastAPI
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

from moderation.app import create_app
from moderation.database import connect
from moderation.domain.models import Listing
from moderation.repositories.items import ItemRepository
from moderation.repositories.users import UserRepository


@pytest.fixture
def app() -> FastAPI:
    return create_app()


@pytest.fixture
def client(app: FastAPI) -> Iterator[TestClient]:
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client


@pytest.fixture
def payload() -> dict[str, object]:
    return {
        "seller_id": 42,
        "is_verified_seller": False,
        "item_id": 101,
        "name": "Велосипед",
        "description": "Городской велосипед в хорошем состоянии.",
        "category": 3,
        "images_qty": 0,
    }


@pytest.fixture
def listing() -> Listing:
    return Listing(
        seller_id=42,
        is_verified_seller=False,
        item_id=101,
        name="Велосипед",
        description="Городской велосипед в хорошем состоянии.",
        category=3,
        images_qty=0,
    )


@pytest_asyncio.fixture
async def async_client(app: FastAPI) -> AsyncIterator[AsyncClient]:
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


@pytest_asyncio.fixture
async def db_connection() -> AsyncIterator[Connection]:
    async with connect() as connection:
        yield connection


@pytest.fixture
def is_verified_seller() -> bool:
    return False


@pytest.fixture
def images_qty() -> int:
    return 0


@pytest_asyncio.fixture
async def seller_id(db_connection: Connection, is_verified_seller: bool) -> AsyncIterator[int]:
    user_id = await UserRepository(db_connection).create(
        first_name="Иван", last_name="Петров", is_verified=is_verified_seller, violations_qty=2
    )
    try:
        yield user_id
    finally:
        await db_connection.execute("DELETE FROM users WHERE id = $1", user_id)


@pytest_asyncio.fixture
async def stored_listing(
    db_connection: Connection,
    seller_id: int,
    listing: Listing,
    is_verified_seller: bool,
    images_qty: int,
) -> AsyncIterator[Listing]:
    item_id = await ItemRepository(db_connection).create(
        seller_id=seller_id,
        name=listing.name,
        description=listing.description,
        category=listing.category,
        images_qty=images_qty,
    )
    try:
        yield replace(
            listing,
            seller_id=seller_id,
            item_id=item_id,
            is_verified_seller=is_verified_seller,
            images_qty=images_qty,
        )
    finally:
        await db_connection.execute("DELETE FROM items WHERE id = $1", item_id)


@pytest.fixture(autouse=True)
def model_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("moderation.services.moderation.sleep", lambda seconds: None)


@pytest.fixture(autouse=True)
def cache_namespace(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_PREFIX", f"moderation-test-{uuid4().hex}")

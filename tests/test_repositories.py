import pytest
from asyncpg import Connection, ForeignKeyViolationError

from moderation.domain.models import Listing
from moderation.repositories.items import ItemRepository

pytestmark = [pytest.mark.asyncio, pytest.mark.integration]


async def test_create_user(db_connection: Connection, seller_id: int) -> None:
    row = await db_connection.fetchrow(
        "SELECT first_name, last_name, is_verified, violations_qty FROM users WHERE id = $1",
        seller_id,
    )

    assert seller_id > 0
    assert row is not None
    assert dict(row) == {
        "first_name": "Иван",
        "last_name": "Петров",
        "is_verified": False,
        "violations_qty": 2,
    }


async def test_create_item_and_fetch_listing(
    db_connection: Connection, stored_listing: Listing
) -> None:
    listing = await ItemRepository(db_connection).get_for_prediction(stored_listing.item_id)

    assert stored_listing.item_id > 0
    assert listing == stored_listing


async def test_create_item_requires_existing_seller(
    db_connection: Connection, listing: Listing
) -> None:
    with pytest.raises(ForeignKeyViolationError):
        await ItemRepository(db_connection).create(
            seller_id=0,
            name=listing.name,
            description=listing.description,
            category=listing.category,
            images_qty=listing.images_qty,
        )

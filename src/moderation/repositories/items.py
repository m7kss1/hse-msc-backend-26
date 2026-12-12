from typing import cast

from asyncpg import Connection

from moderation.domain.models import Listing


class ItemRepository:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    async def create(
        self, *, seller_id: int, name: str, description: str, category: int, images_qty: int
    ) -> int:
        item_id = await self._connection.fetchval(
            """
            INSERT INTO items (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )
        return cast(int, item_id)

    async def get_for_prediction(self, item_id: int) -> Listing | None:
        row = await self._connection.fetchrow(
            """
            SELECT items.id AS item_id, items.seller_id, users.is_verified AS is_verified_seller,
                   items.name, items.description, items.category, items.images_qty
            FROM items
            JOIN users ON users.id = items.seller_id
            WHERE items.id = $1 AND NOT items.is_closed
            FOR SHARE OF items
            """,
            item_id,
        )
        if row is None:
            return None

        return Listing(**row)

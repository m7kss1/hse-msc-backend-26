from typing import cast

from asyncpg import Connection

from moderation.models.domain import Listing


class AdvertisementRepository:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    async def create(
        self, *, seller_id: int, name: str, description: str, category: int, images_qty: int
    ) -> int:
        item_id = await self._connection.fetchval(
            """
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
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
            SELECT advertisements.id AS item_id, advertisements.seller_id,
                   users.is_verified AS is_verified_seller, advertisements.name,
                   advertisements.description, advertisements.category,
                   advertisements.images_qty
            FROM advertisements
            JOIN users ON users.id = advertisements.seller_id
            WHERE advertisements.id = $1 AND NOT advertisements.is_closed
            """,
            item_id,
        )
        return None if row is None else Listing(**row)

    async def is_open(self, item_id: int) -> bool:
        closed = await self._connection.fetchval(
            "SELECT is_closed FROM advertisements WHERE id = $1", item_id
        )
        return closed is False

    async def close(self, item_id: int) -> bool:
        updated = await self._connection.fetchval(
            "UPDATE advertisements SET is_closed = TRUE WHERE id = $1 RETURNING id", item_id
        )
        return updated is not None

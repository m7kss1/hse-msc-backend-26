from typing import cast

from asyncpg import Connection


class UserRepository:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    async def create(
        self, *, first_name: str, last_name: str, is_verified: bool, violations_qty: int
    ) -> int:
        user_id = await self._connection.fetchval(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id
            """,
            first_name,
            last_name,
            is_verified,
            violations_qty,
        )
        return cast(int, user_id)

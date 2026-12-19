from datetime import datetime

from asyncpg import Connection

from moderation.models.schemas import TaskResult


class TaskRepository:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    async def create(self, item_id: int) -> tuple[int, datetime] | None:
        row = await self._connection.fetchrow(
            """
            INSERT INTO moderation_results (item_id)
            SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR SHARE
            RETURNING id, created_at
            """,
            item_id,
        )
        return None if row is None else (row["id"], row["created_at"])

    async def get(self, task_id: int) -> TaskResult | None:
        row = await self._connection.fetchrow(
            """SELECT id AS task_id, status, is_violation, error_message
               FROM moderation_results WHERE id = $1 FOR SHARE""",
            task_id,
        )
        return None if row is None else TaskResult(**row)

    async def complete(self, task_id: int, item_id: int, is_violation: bool) -> bool:
        updated = await self._connection.fetchval(
            """UPDATE moderation_results SET status = 'completed', is_violation = $3,
               processed_at = now() WHERE id = $1 AND item_id = $2 AND status = 'pending'
               RETURNING id""",
            task_id,
            item_id,
            is_violation,
        )
        return updated is not None

    async def fail(self, task_id: int, error_message: str) -> None:
        await self._connection.execute(
            """UPDATE moderation_results SET status = 'failed', error_message = $2,
               processed_at = now() WHERE id = $1 AND status = 'pending'""",
            task_id,
            error_message,
        )

    async def delete_for_item(self, item_id: int) -> list[int]:
        rows = await self._connection.fetch(
            "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
        )
        return [row["id"] for row in rows]

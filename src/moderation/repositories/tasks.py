import json
from uuid import uuid4

from moderation.api.errors import ItemNotFoundError
from moderation.api.schemas import PendingTask, TaskResult
from moderation.database import connect

REQUEST_TOPIC = "moderation.requests"


async def enqueue(item_id: int) -> PendingTask:
    async with connect() as db, db.transaction():
        row = await db.fetchrow(
            """
            INSERT INTO moderation_results (item_id)
            SELECT id FROM items WHERE id = $1 FOR KEY SHARE
            RETURNING id, created_at
            """,
            item_id,
        )
        if row is None:
            raise ItemNotFoundError
        event_id = uuid4()
        payload = {
            "event_id": str(event_id),
            "task_id": row["id"],
            "item_id": item_id,
            "created_at": row["created_at"].isoformat(),
        }
        await db.execute(
            "INSERT INTO outbox (event_id, topic, key, payload) VALUES ($1, $2, $3, $4)",
            event_id,
            REQUEST_TOPIC,
            str(item_id),
            json.dumps(payload),
        )
        return PendingTask(task_id=row["id"])


async def get_task(task_id: int) -> TaskResult | None:
    async with connect() as db:
        row = await db.fetchrow(
            """SELECT id AS task_id, status, is_violation, error_message
               FROM moderation_results WHERE id = $1""",
            task_id,
        )
        return TaskResult(**row) if row else None

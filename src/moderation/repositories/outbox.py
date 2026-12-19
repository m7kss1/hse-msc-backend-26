import json
from uuid import UUID

from asyncpg import Connection

from moderation.models.events import OutboxRecord


class OutboxRepository:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    async def add(
        self, *, event_id: UUID, topic: str, key: str, payload: dict[str, object], trace_id: str
    ) -> None:
        await self._connection.execute(
            """INSERT INTO outbox (event_id, topic, key, payload, trace_id)
               VALUES ($1, $2, $3, $4, $5)""",
            event_id,
            topic,
            key,
            json.dumps(payload),
            trace_id,
        )

    async def next_unpublished(self) -> OutboxRecord | None:
        row = await self._connection.fetchrow(
            """SELECT event_id, topic, key, payload::text AS payload, trace_id FROM outbox
               WHERE published_at IS NULL
               ORDER BY created_at, event_id LIMIT 1 FOR UPDATE SKIP LOCKED"""
        )
        return None if row is None else OutboxRecord(**row)

    async def mark_published(self, event_id: UUID) -> None:
        await self._connection.execute(
            "UPDATE outbox SET published_at = now() WHERE event_id = $1", event_id
        )

    async def unpublished_stats(self) -> tuple[int, float]:
        row = await self._connection.fetchrow(
            """SELECT count(*) AS unpublished,
                      coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8 AS age
               FROM outbox WHERE published_at IS NULL"""
        )
        assert row is not None
        return row["unpublished"], row["age"]

    async def delete_published_before(self, hours: int) -> None:
        await self._connection.execute(
            "DELETE FROM outbox WHERE published_at < now() - make_interval(hours => $1)", hours
        )

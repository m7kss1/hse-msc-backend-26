from uuid import UUID

from asyncpg import Connection


class ProcessedEventRepository:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    async def exists(self, event_id: UUID) -> bool:
        found = await self._connection.fetchval(
            "SELECT 1 FROM processed_events WHERE event_id = $1", event_id
        )
        return found is not None

    async def claim(self, event_id: UUID) -> bool:
        claimed = await self._connection.fetchval(
            """INSERT INTO processed_events (event_id) VALUES ($1)
               ON CONFLICT DO NOTHING RETURNING event_id""",
            event_id,
        )
        return claimed is not None

    async def delete_processed_before(self, hours: int) -> None:
        await self._connection.execute(
            "DELETE FROM processed_events WHERE processed_at < now() - make_interval(hours => $1)",
            hours,
        )

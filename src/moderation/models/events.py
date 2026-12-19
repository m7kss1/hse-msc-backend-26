from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, Field

DbId = Annotated[int, Field(strict=True, gt=0, le=2_147_483_647)]


class ModerationEvent(BaseModel):
    event_id: UUID
    task_id: DbId
    item_id: DbId
    created_at: datetime


class OutboxRecord(BaseModel):
    event_id: UUID
    topic: str
    key: str
    payload: str
    trace_id: str | None

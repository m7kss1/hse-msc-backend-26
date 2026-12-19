import json
import logging
from datetime import UTC, datetime
from pathlib import Path

from moderation.observability.tracing import get_trace_id

logger = logging.getLogger(__name__)


def audit_prediction(item_id: int, result: bool, route: str) -> None:
    record = {
        "time": datetime.now(UTC).isoformat(),
        "item_id": item_id,
        "result": result,
        "route": route,
        "trace_id": get_trace_id(),
    }
    try:
        path = Path("logs/predictions.jsonl")
        path.parent.mkdir(exist_ok=True)
        with path.open("a", encoding="utf-8") as file:
            file.write(json.dumps(record) + "\n")
    except OSError:
        logger.exception("Ошибка записи аудит-лога")

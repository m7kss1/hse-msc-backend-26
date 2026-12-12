import json
import logging
from datetime import UTC, datetime
from pathlib import Path


def audit_prediction(item_id: int, result: bool, route: str) -> None:
    record = {
        "time": datetime.now(UTC).isoformat(),
        "item_id": item_id,
        "result": result,
        "route": route,
    }
    try:
        path = Path("logs/predictions.jsonl")
        path.parent.mkdir(exist_ok=True)
        with path.open("a", encoding="utf-8") as file:
            file.write(json.dumps(record) + "\n")
    except OSError:
        logging.exception("Ошибка записи аудит-лога")

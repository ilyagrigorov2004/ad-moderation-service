import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from request_trace import trace_id

logger = logging.getLogger(__name__)
AUDIT_PATH = Path("logs/predictions.jsonl")


def write_prediction(item_id: int, is_violation: bool, endpoint: str) -> None:
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "trace_id": trace_id.get(),
        "item_id": item_id,
        "is_violation": is_violation,
        "endpoint": endpoint,
    }
    try:
        AUDIT_PATH.parent.mkdir(parents=True, exist_ok=True)
        with AUDIT_PATH.open("a", encoding="utf-8") as audit:
            audit.write(json.dumps(record) + "\n")
    except OSError:
        logger.exception("Не удалось записать результат модерации %s в аудит-лог", item_id)

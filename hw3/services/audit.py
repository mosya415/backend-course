import json
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from observability.tracing import trace_id

logger = logging.getLogger(__name__)


def log_path(name: str) -> Path:
    return Path(os.getenv("MODERATION_LOG_DIR", "logs")) / name


def append_json(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    line = (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")
    # Один append на запись, в том числе когда работают несколько процессов.
    with path.open("ab", buffering=0) as output:
        output.write(line)


def audit_prediction(item_id: int, result: bool, endpoint: str) -> None:
    try:
        append_json(log_path("predictions.jsonl"), {
            "time": datetime.now(UTC).isoformat(),
            "item_id": item_id,
            "is_violation": result,
            "endpoint": endpoint,
            "trace_id": trace_id.get(),
        })
    except OSError:
        logger.exception("Cannot append prediction audit")

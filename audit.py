import json
import logging
from datetime import datetime, timezone
from pathlib import Path


LOG_FILE = Path("logs/predictions.jsonl")


def log_prediction(item_id: int, result: bool, endpoint: str) -> None:
    record = {
        "time": datetime.now(timezone.utc).isoformat(),
        "item_id": item_id,
        "result": result,
        "endpoint": endpoint,
    }
    try:
        LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
        with LOG_FILE.open("a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")
    except OSError:
        logging.exception("Не удалось записать результат для item_id=%s", item_id)

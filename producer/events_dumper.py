"""Часть 5. Дамп событий в NDJSON."""
import json
import os
from datetime import datetime, timezone

from common import config
from common.streaming import build_consumer, poll_batch

DUMP_DIR = "data/dump"


def run() -> None:
    os.makedirs(DUMP_DIR, exist_ok=True)
    consumer = build_consumer("events-dumper", [config.USER_EVENTS_TOPIC])
    while True:
        records = poll_batch(consumer, timeout_s=5.0, max_records=2000)
        if not records:
            continue
        with open(os.path.join(DUMP_DIR, "events.ndjson"), "a", encoding="utf-8") as fh:
            for msg in records:
                try:
                    e = json.loads(msg.value().decode("utf-8"))
                    fh.write(json.dumps({
                        "event_id": e["event_id"],
                        "user_id": e["user_id"],
                        "event_type": e["event_type"],
                        "movie_id": e.get("movie_id", ""),
                        "ab_group": e.get("ab_group", ""),
                        "device": e.get("context", {}).get("device", ""),
                        "hour": e.get("context", {}).get("hour", ""),
                        "ts": e.get("event_time", ""),
                    }, ensure_ascii=False) + "\n")
                except (json.JSONDecodeError, KeyError):
                    continue
        consumer.commit(asynchronous=False)
        print(f"[events-dumper] {datetime.now(timezone.utc).isoformat()} пакет {len(records)}")


if __name__ == "__main__":
    run()

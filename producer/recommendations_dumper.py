"""Часть 5. Дамп рекомендаций в NDJSON."""
import json
import os
from datetime import datetime, timezone

from common import config
from common.streaming import build_consumer, poll_batch

DUMP_DIR = "data/dump"


def run() -> None:
    os.makedirs(DUMP_DIR, exist_ok=True)
    consumer = build_consumer("recommendations-dumper", [config.RECOMMENDATIONS_TOPIC])
    while True:
        records = poll_batch(consumer, timeout_s=5.0, max_records=2000)
        if not records:
            continue
        with open(os.path.join(DUMP_DIR, "recommendations.ndjson"), "a", encoding="utf-8") as fh:
            for msg in records:
                try:
                    r = json.loads(msg.value().decode("utf-8"))
                    fh.write(json.dumps({
                        "recommendation_id": r["recommendation_id"],
                        "event_id": r["event_id"],
                        "user_id": r["user_id"],
                        "source_movie_id": r.get("source_movie_id", ""),
                        "ab_group": r.get("ab_group", ""),
                        "strategy": r.get("strategy", ""),
                        "engine_latency_ms": r.get("engine_latency_ms", ""),
                        "n_recommendations": len(r.get("recommendations", [])),
                        "ts": datetime.now(timezone.utc).isoformat(),
                    }, ensure_ascii=False) + "\n")
                except (json.JSONDecodeError, KeyError):
                    continue
        consumer.commit(asynchronous=False)
        print(f"[recs-dumper] {datetime.now(timezone.utc).isoformat()} пакет {len(records)}")


if __name__ == "__main__":
    run()

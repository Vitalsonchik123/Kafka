"""Часть 1. Обработчик логов."""
import json
from datetime import datetime, timezone

from prometheus_client import Counter, start_http_server

from common import config, state
from common.streaming import build_consumer, build_producer, poll_batch, produce_json

STATS_FILE = "log-stats.json"
LEVELS = ("INFO", "WARN", "ERROR", "DEBUG")

COUNTERS = Counter("logs_processed_total", "Обработано логов", ["level"])
FORWARDED = Counter("logs_forwarded_total", "Отфильтровано", ["topic"])
DLQ = Counter("logs_dlq_total", "Ошибки в DLQ")


def route(level: str):
    if level == "ERROR":
        return config.ERROR_LOGS_TOPIC
    if level == "DEBUG":
        return config.DEBUG_LOGS_TOPIC
    return None


def load_stats():
    stats = state.load(STATS_FILE, None)
    if stats is None:
        stats = {lvl: 0 for lvl in LEVELS}
        stats.update({"total": 0, "offsets": {}, "updated_at": None})
    return stats


def run() -> None:
    start_http_server(9101)
    consumer = build_consumer(config.LOG_PROCESSOR_GROUP, [config.WEB_LOGS_TOPIC])
    producer = build_producer()
    stats = load_stats()
    print("[logs-proc] стартовал")

    while True:
        records = poll_batch(consumer, timeout_s=1.0, max_records=500)
        if not records:
            continue
        for msg in records:
            key = f"{msg.topic()}:{msg.partition()}"
            if msg.offset() < stats["offsets"].get(key, 0):
                continue
            try:
                entry = json.loads(msg.value().decode("utf-8"))
                level = entry["level"]
            except (json.JSONDecodeError, KeyError, UnicodeDecodeError):
                produce_json(producer, config.ETL_DLQ_TOPIC, "log", {
                    "reason": "json_error",
                    "raw": msg.value().decode("utf-8", errors="replace")[:2000],
                })
                DLQ.inc()
                continue
            if level not in LEVELS:
                DLQ.inc()
                continue

            stats[level] += 1
            stats["total"] += 1
            stats["offsets"][key] = msg.offset() + 1
            COUNTERS.labels(level=level).inc()

            target = route(level)
            if target:
                produce_json(producer, target, entry.get("service"), entry)
                FORWARDED.labels(topic=target).inc()

        producer.flush(timeout=10)
        consumer.commit(asynchronous=False)
        stats["updated_at"] = datetime.now(timezone.utc).isoformat()
        state.save(STATS_FILE, stats)
        print(f"[logs-proc] INFO={stats['INFO']} WARN={stats['WARN']} "
              f"ERROR={stats['ERROR']} DEBUG={stats['DEBUG']}")


if __name__ == "__main__":
    run()

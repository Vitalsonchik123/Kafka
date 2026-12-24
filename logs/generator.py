"""Часть 1. Генератор логов."""
import argparse
import random
import time
import uuid
from datetime import datetime, timezone

from common import config
from common.streaming import build_producer, produce_json

SERVICES = ["orders", "payments", "auth", "cart", "search"]
MESSAGES = {
    "INFO": ["order created", "payment accepted", "user logged in"],
    "WARN": ["slow query", "retry scheduled", "deprecated api"],
    "ERROR": ["database timeout", "payment gateway 500", "null pointer"],
    "DEBUG": ["cache miss", "request payload", "connection pool"],
}


def make_log(level: str) -> dict:
    return {
        "ts": datetime.now(timezone.utc).isoformat(),
        "service": random.choice(SERVICES),
        "level": level,
        "message": random.choice(MESSAGES[level]),
        "trace_id": uuid.uuid4().hex,
    }


def run(rounds: int = 90, sleep_s: float = 1.0) -> None:
    producer = build_producer()
    for i in range(rounds):
        for level in ("INFO", "WARN", "ERROR", "DEBUG"):
            entry = make_log(level)
            produce_json(producer, config.WEB_LOGS_TOPIC, entry["service"], entry)
        producer.flush(timeout=5)
        print(f"[logs-gen] раунд {i + 1}/{rounds}")
        time.sleep(sleep_s)
    producer.flush(timeout=10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=90)
    parser.add_argument("--sleep", type=float, default=1.0)
    args = parser.parse_args()
    random.seed(config.RANDOM_SEED)
    run(args.rounds, args.sleep)

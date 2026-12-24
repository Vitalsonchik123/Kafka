"""Часть 3. Генератор транзакций."""
import argparse
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from common import config
from common.streaming import build_producer, produce_json

COUNTRIES = ["BR", "US", "DE", "RU", "PT", "FR"]
DEVICES = [f"d{i:02d}" for i in range(1, 40)]
CARDS = [f"c{i:02d}" for i in range(1, 60)]
USERS = [f"u{i:04d}" for i in range(1, 200)]
HOME = {u: random.choice(COUNTRIES) for u in USERS}
AGE = {u: random.randint(0, 1200) for u in USERS}


def make_txn(now: datetime, force: str = None) -> dict:
    user = random.choice(USERS)
    txn = {
        "txn_id": uuid.uuid4().hex,
        "user_id": user,
        "ts": now.isoformat(),
        "amount": round(random.uniform(10, 900), 2),
        "country": HOME[user],
        "user_country": HOME[user],
        "device_id": random.choice(DEVICES),
        "card_id": random.choice(CARDS),
        "account_age_days": AGE[user],
    }
    if force == "big":
        txn["amount"] = round(random.uniform(1250, 4800), 2)
    elif force == "new_device":
        txn["device_id"] = "d-new-" + uuid.uuid4().hex[:6]
        txn["account_age_days"] = random.randint(0, 2)
    elif force == "mismatch":
        txn["country"] = random.choice([c for c in COUNTRIES if c != HOME[user]])
    elif force == "cards":
        txn["card_id"] = "c-" + uuid.uuid4().hex[:4]
    return txn


def run(rounds: int = 120, sleep_s: float = 1.0) -> None:
    producer = build_producer()
    now = datetime.now(timezone.utc)
    burst_user = random.choice(USERS)
    for i in range(rounds):
        for _ in range(random.randint(3, 6)):
            txn = make_txn(now)
            produce_json(producer, config.TRANSACTIONS_TOPIC, txn["user_id"], txn)
        for force in ("big", "new_device", "mismatch", "cards"):
            txn = make_txn(now, force)
            produce_json(producer, config.TRANSACTIONS_TOPIC, txn["user_id"], txn)
        for _ in range(6):
            txn = make_txn(now, "burst")
            txn["user_id"] = burst_user
            produce_json(producer, config.TRANSACTIONS_TOPIC, burst_user, txn)
        producer.flush(timeout=10)
        now += timedelta(seconds=max(sleep_s, 0.001))
        print(f"[fraud-gen] раунд {i + 1}/{rounds}")
        time.sleep(sleep_s)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=120)
    parser.add_argument("--sleep", type=float, default=1.0)
    args = parser.parse_args()
    random.seed(config.RANDOM_SEED)
    run(args.rounds, args.sleep)

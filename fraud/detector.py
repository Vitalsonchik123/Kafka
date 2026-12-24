"""Часть 3. Детектор мошенничества."""
import json
import time
from collections import defaultdict, deque
from datetime import datetime

from prometheus_client import Counter, Histogram, start_http_server
import numpy as np

from common import config
from common.streaming import build_consumer, build_producer, poll_batch, produce_json
from fraud.model import load_model

RULES = Counter("fraud_rules_hit_total", "Срабатывания правил", ["rule"])
ALERTS = Counter("fraud_alerts_total", "Алерты", ["priority"])
LATENCY = Histogram("fraud_process_latency_ms", "Задержка, мс")
PROCESSED = Counter("fraud_transactions_total", "Обработано транзакций")
DLQ = Counter("fraud_dlq_total", "Ошибки в DLQ")


class UserState:
    def __init__(self):
        self.attempts = deque()
        self.cards = defaultdict(deque)
        self.devices = set()


def detect(txn: dict, st: UserState, model):
    ts = datetime.fromisoformat(txn["ts"])
    reasons = []

    if txn["amount"] > config.FRAUD_AMOUNT_THRESHOLD:
        reasons.append("large_amount")

    st.attempts.append(ts)
    limit = config.FRAUD_ATTEMPTS_WINDOW_MIN * 60
    while st.attempts and (ts - st.attempts[0]).total_seconds() > limit:
        st.attempts.popleft()
    if len(st.attempts) >= config.FRAUD_ATTEMPTS_THRESHOLD:
        reasons.append("many_attempts")

    is_new_device = txn["device_id"] not in st.devices
    st.devices.add(txn["device_id"])
    if is_new_device and txn["account_age_days"] < 3:
        reasons.append("new_device")

    if txn["country"] != txn["user_country"]:
        reasons.append("country_mismatch")

    st.cards[txn["card_id"]].append(ts)
    limit_h = config.FRAUD_CARDS_WINDOW_MIN * 60
    for dq in st.cards.values():
        while dq and (ts - dq[0]).total_seconds() > limit_h:
            dq.popleft()
    unique_recent = sum(1 for dq in st.cards.values() if dq)
    if unique_recent >= config.FRAUD_CARDS_THRESHOLD:
        reasons.append("many_cards")

    feats = np.array([[
        txn["amount"] / 5000,
        len(st.attempts) / 12,
        unique_recent / 8,
        int(is_new_device),
        int(txn["country"] != txn["user_country"]),
        txn["account_age_days"] / 900,
    ]])
    score = float(model.predict_proba(feats)[0][1])
    return reasons, score, unique_recent


def run() -> None:
    start_http_server(9102)
    model = load_model()
    consumer = build_consumer(config.FRAUD_DETECTOR_GROUP, [config.TRANSACTIONS_TOPIC])
    producer = build_producer()
    users = defaultdict(UserState)
    print("[fraud-detector] стартовал")

    while True:
        records = poll_batch(consumer, timeout_s=1.0, max_records=500)
        if not records:
            continue
        for msg in records:
            t0 = time.monotonic()
            try:
                txn = json.loads(msg.value().decode("utf-8"))
                reasons, score, _ = detect(txn, users[txn["user_id"]], model)
            except (json.JSONDecodeError, KeyError, ValueError):
                DLQ.inc()
                continue
            PROCESSED.inc()
            for r in reasons:
                RULES.labels(rule=r).inc()
            latency = (time.monotonic() - t0) * 1000
            LATENCY.observe(latency)

            if reasons or score >= 0.5:
                priority = "high" if len(reasons) >= 2 or score >= 0.75 else "medium"
                ALERTS.labels(priority=priority).inc()
                produce_json(producer, config.FRAUD_ALERTS_TOPIC, txn["user_id"], {
                    "alert_id": "al-" + txn["txn_id"][:12],
                    "txn_id": txn["txn_id"],
                    "user_id": txn["user_id"],
                    "ts": txn["ts"],
                    "amount": txn["amount"],
                    "rules_hit": reasons,
                    "ml_score": round(score, 4),
                    "priority": priority,
                    "process_latency_ms": round(latency, 2),
                })
        producer.flush(timeout=10)
        consumer.commit(asynchronous=False)


if __name__ == "__main__":
    run()

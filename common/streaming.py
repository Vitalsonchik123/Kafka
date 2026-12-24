"""Утилиты Kafka для сервисов."""
import json
import time

from confluent_kafka import Consumer, KafkaError, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from common import config


def build_producer() -> Producer:
    return Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 20,
        "batch.size": 32768,
        "compression.type": "lz4",
    })


def build_consumer(group_id: str, topics, earliest: bool = True) -> Consumer:
    return Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "auto.offset.reset": "earliest" if earliest else "latest",
        "enable.auto.commit": False,
        "session.timeout.ms": 15000,
    })


def ensure_topics(spec: dict) -> None:
    rf = config.REPLICATION_FACTOR
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS})
    existing = set(admin.list_topics(timeout=15).topics.keys())
    to_create = [
        NewTopic(name, num_partitions=parts, replication_factor=rf)
        for name, parts in spec.items()
        if name not in existing
    ]
    if not to_create:
        print("[topics] все топики уже существуют")
        return
    futures = admin.create_topics(to_create)
    for name, fut in futures.items():
        try:
            fut.result()
            print(f"[topics] создан {name}")
        except Exception as exc:
            print(f"[topics] ошибка {name}: {exc}")


def produce_json(producer: Producer, topic: str, key, value: dict) -> None:
    producer.produce(
        topic,
        key=key,
        value=json.dumps(value, ensure_ascii=False, default=str),
        on_error=lambda err, msg: print(f"[kafka] ошибка отправки {msg.topic()}: {err}"),
    )


def poll_batch(consumer: Consumer, timeout_s: float = 1.0, max_records: int = 500):
    records = []
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline and len(records) < max_records:
        msg = consumer.poll(0.2)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            print(f"[kafka] ошибка чтения: {msg.error()}")
            continue
        records.append(msg)
    return records

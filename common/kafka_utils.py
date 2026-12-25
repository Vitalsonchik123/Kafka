"""Kafka-утилиты и идемпотентное создание топиков."""
from __future__ import annotations

import json
import logging
import time
from typing import Any

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

logger = logging.getLogger(__name__)

TOPIC_SPECS = {
    "movies": {"partitions": 3, "replication_factor": 3},
    "user-events": {"partitions": 3, "replication_factor": 3},
    "recommendations": {"partitions": 3, "replication_factor": 3},
    "recommendations-dlq": {"partitions": 1, "replication_factor": 1},
}


def json_dumps(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def json_loads(value: bytes) -> Any:
    return json.loads(value.decode("utf-8"))


def build_producer(bootstrap_servers: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "linger.ms": 0,
            "acks": "all",
            "enable.idempotence": False,
            "compression.type": "snappy",
            "client.id": "movie-recommendation-producer",
        }
    )


def build_consumer(
    bootstrap_servers: str,
    group_id: str,
    topics: list[str],
    *,
    earliest: bool = False,
) -> Consumer:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest" if earliest else "latest",
            "enable.auto.commit": False,
            "fetch.min.bytes": 1,
            "fetch.wait.max.ms": 100,
            "session.timeout.ms": 10000,
            "client.id": group_id,
        }
    )
    consumer.subscribe(topics)
    return consumer


def delivery_report(err, msg) -> None:  # pragma: no cover
    if err is not None:
        logger.error("Kafka delivery failed: %s", err)


def publish_json(producer: Producer, topic: str, key: str | None, value: Any) -> None:
    producer.produce(
        topic=topic,
        key=key.encode("utf-8") if key else None,
        value=json_dumps(value),
        callback=delivery_report,
    )
    producer.poll(0)


def ensure_topics(bootstrap_servers: str, specs: dict[str, dict[str, int]] | None = None) -> None:
    """Создаёт топики, если их нет. Безопасно вызывать из каждого сервиса."""
    specs = specs or TOPIC_SPECS
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = set(admin.list_topics(timeout=10).topics.keys())
    to_create = [
        NewTopic(topic, num_partitions=cfg["partitions"], replication_factor=cfg["replication_factor"])
        for topic, cfg in specs.items()
        if topic not in existing
    ]
    if not to_create:
        logger.info("Kafka topics already exist: %s", ", ".join(specs))
        return

    futures = admin.create_topics(to_create)
    for topic, future in futures.items():
        try:
            future.result()
            logger.info("Created topic: %s", topic)
        except Exception as exc:  # noqa: BLE001
            if "already exists" in str(exc).lower():
                logger.info("Topic already exists: %s", topic)
            else:
                logger.warning("Could not create topic %s: %s", topic, exc)


def ensure_topics_with_retry(
    bootstrap_servers: str,
    specs: dict[str, dict[str, int]] | None = None,
    *,
    retries: int = 15,
    delay_seconds: float = 2.0,
) -> None:
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            ensure_topics(bootstrap_servers, specs)
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            logger.warning("Kafka is not ready (%s/%s): %s", attempt, retries, exc)
            time.sleep(delay_seconds)
    if last_error:
        raise last_error

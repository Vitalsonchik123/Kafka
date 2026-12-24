"""Потоковый рекомендатель: user-events -> гибридная модель -> recommendations."""
from __future__ import annotations

import json
import logging
import signal
import uuid
from collections import Counter, deque
from typing import Any

from confluent_kafka import KafkaError

from common.config import SETTINGS
from common.kafka_utils import build_consumer, build_producer, ensure_topics_with_retry, publish_json
from common.time_utils import iso_now, parse_iso, utc_now
from recommender.engine import MovieNotFoundError, RecommendationEngine

logger = logging.getLogger("recommender")


class Metrics:
    def __init__(self) -> None:
        self.processed = 0
        self.empty = 0
        self.by_type: Counter[str] = Counter()
        self.by_ab: Counter[str] = Counter()
        self.engine_latencies: deque[float] = deque(maxlen=2000)
        self.end_to_end_latencies: deque[float] = deque(maxlen=2000)

    def add(self, event_type: str, ab_group: str, engine_ms: float, end_to_end_ms: float, count: int) -> None:
        self.processed += 1
        self.by_type[event_type] += 1
        self.by_ab[ab_group] += 1
        self.engine_latencies.append(engine_ms)
        self.end_to_end_latencies.append(end_to_end_ms)
        if count == 0:
            self.empty += 1

    @staticmethod
    def _p95(values: deque[float]) -> float:
        if not values:
            return 0.0
        ordered = sorted(values)
        return ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))]

    def summary(self) -> dict[str, Any]:
        return {
            "processed": self.processed,
            "empty_recommendations": self.empty,
            "by_event_type": dict(self.by_type),
            "by_ab_group": dict(self.by_ab),
            "engine_p95_ms": round(self._p95(self.engine_latencies), 1),
            "end_to_end_p95_ms": round(self._p95(self.end_to_end_latencies), 1),
        }


def build_recommendation(event: dict[str, Any], recommendations: list, engine_ms: float, end_to_end_ms: float) -> dict[str, Any]:
    event_type = str(event.get("event_type", "view"))
    strategy = "content+cf" if event_type != "search" else "content"
    return {
        "recommendation_id": f"rec-{uuid.uuid4().hex[:12]}",
        "event_id": event["event_id"],
        "user_id": event["user_id"],
        "event_time": event["event_time"],
        "created_at": iso_now(),
        "event_type": event_type,
        "source_movie_id": event.get("movie_id"),
        "query": event.get("query"),
        "ab_group": str(event.get("ab_group", "A")),
        "strategy": strategy,
        "engine_version": RecommendationEngine.ENGINE_VERSION,
        "engine_latency_ms": round(engine_ms, 2),
        "end_to_end_latency_ms": round(end_to_end_ms, 2),
        "recommendations": [item.to_dict() for item in recommendations],
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ensure_topics_with_retry(SETTINGS.bootstrap_servers)
    engine = RecommendationEngine(
        SETTINGS.movies_csv,
        n_users=SETTINGS.engine_users,
        seed=SETTINGS.random_seed,
        top_n=SETTINGS.top_n,
    )
    logger.info("Engine ready: %s", json.dumps(engine.stats(), ensure_ascii=False))

    consumer = build_consumer(
        SETTINGS.bootstrap_servers,
        SETTINGS.recommender_group,
        [SETTINGS.user_events_topic],
        earliest=True,
    )
    producer = build_producer(SETTINGS.bootstrap_servers)
    metrics = Metrics()
    running = True

    def stop(*_args) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    logger.info(
        "Recommender started: bootstrap=%s input=%s output=%s top_n=%s",
        SETTINGS.bootstrap_servers,
        SETTINGS.user_events_topic,
        SETTINGS.recommendations_topic,
        SETTINGS.top_n,
    )

    try:
        while running:
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka error: %s", msg.error())
                continue

            try:
                event = json.loads(msg.value().decode("utf-8"))
                event_type = str(event.get("event_type", "view"))
                ab_group = str(event.get("ab_group", "A"))
                context = event.get("context") or {}

                engine_started = utc_now()
                if event_type == "search":
                    recommendations = engine.recommend_by_query(
                        str(event.get("query") or ""),
                        top_n=SETTINGS.top_n,
                        ab_group=ab_group,
                        context=context,
                    )
                else:
                    try:
                        recommendations = engine.recommend_by_movie(
                            int(event.get("movie_id")),
                            top_n=SETTINGS.top_n,
                            ab_group=ab_group,
                            context=context,
                        )
                    except (MovieNotFoundError, TypeError, ValueError):
                        recommendations = engine.recommend_by_query(
                            str(event.get("query") or ""),
                            top_n=SETTINGS.top_n,
                            ab_group=ab_group,
                            context=context,
                        )
                engine_ms = (utc_now() - engine_started).total_seconds() * 1000.0
                end_to_end_ms = (utc_now() - parse_iso(event["event_time"])).total_seconds() * 1000.0

                recommendation = build_recommendation(event, recommendations, engine_ms, end_to_end_ms)
                publish_json(
                    producer,
                    SETTINGS.recommendations_topic,
                    str(event.get("user_id", "")),
                    recommendation,
                )
                metrics.add(event_type, ab_group, engine_ms, end_to_end_ms, len(recommendations))
                if metrics.processed <= 5 or metrics.processed % 25 == 0:
                    top_titles = [item.title for item in recommendations[:3]]
                    logger.info(
                        "rec user=%s type=%s ab=%s engine=%.1fms e2e=%.1fms top=%s",
                        event.get("user_id"),
                        event_type,
                        ab_group,
                        engine_ms,
                        end_to_end_ms,
                        top_titles,
                    )
                if metrics.processed % 50 == 0:
                    logger.info("Stats: %s", json.dumps(metrics.summary(), ensure_ascii=False))

                consumer.commit(message=msg, asynchronous=False)
            except Exception as exc:  # noqa: BLE001
                logger.exception("Failed to process event: %s", exc)
                try:
                    publish_json(
                        producer,
                        SETTINGS.dlq_topic,
                        None,
                        {
                            "error": str(exc),
                            "raw": msg.value().decode("utf-8", errors="replace"),
                            "failed_at": iso_now(),
                        },
                    )
                finally:
                    consumer.commit(message=msg, asynchronous=False)
    except KeyboardInterrupt:
        logger.info("Stopping recommender...")
    finally:
        consumer.close()
        producer.flush(10)
        logger.info("Final stats: %s", json.dumps(metrics.summary(), ensure_ascii=False))


if __name__ == "__main__":
    main()

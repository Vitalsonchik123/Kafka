"""Настройки проекта (переменные окружения)."""
from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


def _float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except ValueError:
        return default


@dataclass(frozen=True)
class Settings:
    # Kafka
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    movies_topic: str = os.getenv("MOVIES_TOPIC", "movies")
    user_events_topic: str = os.getenv("USER_EVENTS_TOPIC", "user-events")
    recommendations_topic: str = os.getenv("RECOMMENDATIONS_TOPIC", "recommendations")
    dlq_topic: str = os.getenv("DLQ_TOPIC", "recommendations-dlq")

    recommender_group: str = os.getenv("RECOMMENDER_GROUP", "movie-recommender")

    # Данные и модель
    movies_csv: str = os.getenv("MOVIES_CSV", "data/top10K-TMDB-movies.csv")
    top_n: int = _int("TOP_N", 10)
    engine_users: int = _int("ENGINE_USERS", 300)
    random_seed: int = _int("RANDOM_SEED", 42)

    # Генератор событий
    events_per_second: float = _float("EVENTS_PER_SECOND", 5.0)
    event_generator_start_delay: int = _int("EVENT_GENERATOR_START_DELAY_SECONDS", 10)
    movie_producer_rate: float = _float("MOVIE_PRODUCER_RATE", 1000.0)
    movie_producer_sleep_seconds: int = _int("MOVIE_PRODUCER_SLEEP_SECONDS", 3600)

    # API
    api_host: str = os.getenv("API_HOST", "0.0.0.0")
    api_port: int = _int("API_PORT", 8000)


SETTINGS = Settings()

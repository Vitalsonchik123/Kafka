"""Генерирует поток пользовательских событий по фильмам TMDB."""
from __future__ import annotations

import argparse
import logging
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime

from common.config import SETTINGS
from common.kafka_utils import build_producer, ensure_topics_with_retry, publish_json
from common.time_utils import to_iso, utc_now
from recommender.engine import load_movies_df

logger = logging.getLogger("event-generator")

EVENT_WEIGHTS = [("view", 0.70), ("like", 0.20), ("search", 0.10)]
DEVICES = ["mobile", "web", "tv", "tablet"]


@dataclass
class UserProfile:
    user_id: str
    ab_group: str
    preferred_genre: str
    device: str


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Генератор пользовательских событий")
    parser.add_argument("--rate", type=float, default=SETTINGS.events_per_second)
    parser.add_argument("--users", type=int, default=200)
    parser.add_argument("--seed", type=int, default=SETTINGS.random_seed)
    parser.add_argument("--limit", type=int, default=0)
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args()
    rng = random.Random(args.seed)
    now = utc_now()

    ensure_topics_with_retry(SETTINGS.bootstrap_servers)
    df = load_movies_df(SETTINGS.movies_csv)
    movie_rows = df[["id", "title", "genres"]].to_dict("records")
    all_genres = sorted({genre for genres in df["genres"].tolist() for genre in genres})
    logger.info("Loaded %s movies, %s genres", len(movie_rows), len(all_genres))

    users: list[UserProfile] = []
    for index in range(max(1, args.users)):
        users.append(
            UserProfile(
                user_id=f"u{index + 1:04d}",
                ab_group="A" if index % 2 == 0 else "B",
                preferred_genre=rng.choice(all_genres),
                device=rng.choice(DEVICES),
            )
        )

    event_types = [name for name, _ in EVENT_WEIGHTS]
    event_weights = [weight for _, weight in EVENT_WEIGHTS]
    producer = build_producer(SETTINGS.bootstrap_servers)
    sent = 0
    started = time.monotonic()

    if SETTINGS.event_generator_start_delay > 0:
        logger.info("Waiting %ss for recommender/API warm-up", SETTINGS.event_generator_start_delay)
        time.sleep(SETTINGS.event_generator_start_delay)

    logger.info(
        "Event generator started: bootstrap=%s topic=%s rate=%.1f/s users=%s",
        SETTINGS.bootstrap_servers,
        SETTINGS.user_events_topic,
        args.rate,
        len(users),
    )

    try:
        while True:
            user = rng.choice(users)
            movie = rng.choice(movie_rows)
            event_type = rng.choices(event_types, weights=event_weights, k=1)[0]
            event_time = utc_now()
            query = None
            if event_type == "search":
                # Поисковый запрос — название или жанр случайного фильма.
                query = movie["title"] if rng.random() < 0.6 else rng.choice(movie["genres"] or all_genres)

            event = {
                "event_id": f"evt-{uuid.uuid4().hex[:12]}",
                "event_time": to_iso(event_time),
                "user_id": user.user_id,
                "event_type": event_type,
                "movie_id": int(movie["id"]),
                "query": query,
                "ab_group": user.ab_group,
                "context": {
                    "device": user.device,
                    "hour": event_time.hour,
                    "preferred_genre": user.preferred_genre,
                },
            }
            publish_json(producer, SETTINGS.user_events_topic, user.user_id, event)
            sent += 1
            if sent % 100 == 0:
                elapsed = max(time.monotonic() - started, 1e-9)
                logger.info("Sent %s events (%.1f ev/s)", sent, sent / elapsed)
            if args.limit and sent >= args.limit:
                break
            producer.poll(0)
            time.sleep(max(0.0, 1.0 / max(args.rate, 0.01)))
    except KeyboardInterrupt:
        logger.info("Stopping event generator...")
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()

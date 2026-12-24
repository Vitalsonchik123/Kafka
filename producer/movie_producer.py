"""Публикует каталог фильмов TMDB в Kafka-топик movies."""
from __future__ import annotations

import argparse
import logging
import time

from common.config import SETTINGS
from common.kafka_utils import build_producer, ensure_topics_with_retry, publish_json
from recommender.engine import load_movies_df, movie_record

logger = logging.getLogger("movie-producer")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Загрузка каталога TMDB в Kafka")
    parser.add_argument("--rate", type=float, default=SETTINGS.movie_producer_rate)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--no-sleep", action="store_true")
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args()

    ensure_topics_with_retry(SETTINGS.bootstrap_servers)
    df = load_movies_df(SETTINGS.movies_csv)
    logger.info("Loaded %s movies from %s", len(df), SETTINGS.movies_csv)

    producer = build_producer(SETTINGS.bootstrap_servers)
    sent = 0
    started = time.monotonic()
    for _, row in df.iterrows():
        record = movie_record(row)
        publish_json(producer, SETTINGS.movies_topic, str(record["movie_id"]), record)
        sent += 1
        if sent % 1000 == 0:
            logger.info("Published %s movies", sent)
        if args.limit and sent >= args.limit:
            break
        if args.rate > 0:
            time.sleep(1.0 / args.rate)

    producer.flush(30)
    elapsed = max(time.monotonic() - started, 1e-9)
    logger.info("Catalog published: %s movies in %.1fs (%.0f movies/s)", sent, elapsed, sent / elapsed)

    if not args.no_sleep and SETTINGS.movie_producer_sleep_seconds > 0:
        logger.info("Sleeping %ss to keep the service alive", SETTINGS.movie_producer_sleep_seconds)
        time.sleep(SETTINGS.movie_producer_sleep_seconds)


if __name__ == "__main__":
    main()

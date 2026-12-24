"""Часть 5. Загрузка в ClickHouse."""
import json
from datetime import datetime, timezone

import clickhouse_connect
from prometheus_client import Counter, Gauge, start_http_server

from common import config
from common.streaming import build_consumer, poll_batch

client = clickhouse_connect.get_client(
    host=config.CLICKHOUSE_HOST, port=config.CLICKHOUSE_PORT,
    database=config.CLICKHOUSE_DATABASE,
    username=config.CLICKHOUSE_USER, password=config.CLICKHOUSE_PASSWORD,
)

WRITTEN = Counter("etl_written_total", "Записей вставлено", ["source"])
DLQ = Counter("etl_dlq_total", "Ошибки в DLQ")
BATCH = Gauge("etl_batch_rows", "Строк в пакете")


def _f(x, default=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def normalize_movie(r: dict) -> tuple:
    return (int(_f(r.get("movie_id"))), r.get("title", ""), r.get("genres", ""),
            r.get("original_language", ""), int(_f(r.get("release_year"))),
            _f(r.get("vote_average")), _f(r.get("popularity")))


def normalize_event(r: dict) -> tuple:
    return (r.get("event_id", ""), r.get("user_id", ""), r.get("event_type", ""),
            int(_f(r.get("movie_id"))), r.get("ab_group", ""), r.get("device", ""),
            int(_f(r.get("hour"))), r.get("ts", ""))


def normalize_rec(r: dict) -> tuple:
    return (r.get("recommendation_id", ""), r.get("event_id", ""), r.get("user_id", ""),
            int(_f(r.get("source_movie_id"))), r.get("ab_group", ""), r.get("strategy", ""),
            _f(r.get("engine_latency_ms")), int(_f(r.get("n_recommendations"))), r.get("ts", ""))


def run() -> None:
    start_http_server(9103)
    consumer = build_consumer(config.ETL_LOADER_GROUP, [
        config.RAW_MOVIES_TOPIC, config.RAW_EVENTS_TOPIC, config.RAW_RECOMMENDATIONS_TOPIC,
    ])
    topic_source = {
        config.RAW_MOVIES_TOPIC: "movies",
        config.RAW_EVENTS_TOPIC: "events",
        config.RAW_RECOMMENDATIONS_TOPIC: "recommendations",
    }
    print("[etl-loader] стартовал")

    while True:
        records = poll_batch(consumer, timeout_s=1.0, max_records=5000)
        if not records:
            continue
        rows = {"movies": [], "events": [], "recommendations": []}
        for msg in records:
            source = topic_source.get(msg.topic())
            try:
                rec = json.loads(msg.value().decode("utf-8"))
                if source == "movies":
                    rows["movies"].append(normalize_movie(rec))
                elif source == "events":
                    rows["events"].append(normalize_event(rec))
                else:
                    rows["recommendations"].append(normalize_rec(rec))
            except (json.JSONDecodeError, ValueError, TypeError):
                DLQ.inc()

        total = sum(len(v) for v in rows.values())
        if total == 0:
            continue
        BATCH.set(total)

        inserts = {
            "movies": ("dim_movies", ["movie_id", "title", "genres", "original_language",
                                      "release_year", "vote_average", "popularity"]),
            "events": ("fact_events", ["event_id", "user_id", "event_type", "movie_id",
                                       "ab_group", "device", "hour", "ts"]),
            "recommendations": ("fact_recommendations",
                                ["recommendation_id", "event_id", "user_id", "source_movie_id",
                                 "ab_group", "strategy", "engine_latency_ms",
                                 "n_recommendations", "ts"]),
        }
        for source, data in rows.items():
            if not data:
                continue
            table, cols = inserts[source]
            try:
                client.insert(table, data, column_names=cols)
                WRITTEN.labels(source=source).inc(len(data))
            except Exception as exc:
                print(f"[etl-loader] ошибка вставки {source}: {exc}")
                DLQ.inc(len(data))

        consumer.commit(asynchronous=False)
        print(f"[etl-loader] {datetime.now(timezone.utc).isoformat()} "
              f"movies={len(rows['movies'])} events={len(rows['events'])} "
              f"recs={len(rows['recommendations'])}")


if __name__ == "__main__":
    run()

"""REST API рекомендательной системы (FastAPI)."""
from __future__ import annotations

import logging
import uuid
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from pydantic import BaseModel, Field

from common.config import SETTINGS
from common.kafka_utils import build_producer, ensure_topics_with_retry, publish_json
from common.time_utils import iso_now, to_iso, utc_now
from recommender.engine import MovieNotFoundError, RecommendationEngine

logger = logging.getLogger("api")


class EventRequest(BaseModel):
    user_id: str = Field(..., min_length=1, examples=["u0001"])
    movie_id: int | None = Field(default=None, examples=[278])
    event_type: str = Field(default="view", pattern="^(view|like|search)$")
    query: str | None = Field(default=None, examples=["space adventure"])
    ab_group: str = Field(default="A", pattern="^[AB]$")
    context: dict[str, Any] = Field(default_factory=dict)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ensure_topics_with_retry(SETTINGS.bootstrap_servers)
    engine = RecommendationEngine(
        SETTINGS.movies_csv,
        n_users=SETTINGS.engine_users,
        seed=SETTINGS.random_seed,
        top_n=SETTINGS.top_n,
    )
    producer = build_producer(SETTINGS.bootstrap_servers)
    app.state.engine = engine
    app.state.producer = producer
    logger.info("API engine ready: %s", engine.stats())
    yield
    producer.flush(5)


app = FastAPI(
    title="TMDB Movie Recommendation API",
    description="Гибридный рекомендатель: TF-IDF + item-item collaborative filtering + контекст.",
    version="1.0.0",
    lifespan=lifespan,
)


def get_engine(request: Request) -> RecommendationEngine:
    return request.app.state.engine


@app.get("/health")
def health(request: Request) -> dict[str, Any]:
    engine = get_engine(request)
    return {"status": "ok", "engine": engine.stats()}


@app.get("/stats")
def stats(request: Request) -> dict[str, Any]:
    return get_engine(request).stats()


@app.get("/movies/{movie_id}")
def movie(movie_id: int, request: Request) -> dict[str, Any]:
    result = get_engine(request).get_movie(movie_id)
    if result is None:
        raise HTTPException(status_code=404, detail=f"Movie {movie_id} not found")
    return result


@app.get("/recommendations/{movie_id}")
def recommendations(
    movie_id: int,
    request: Request,
    top_n: int = Query(default=10, ge=1, le=50),
    ab_group: str = Query(default="A", pattern="^[AB]$"),
    preferred_genre: str | None = Query(default=None),
) -> dict[str, Any]:
    engine = get_engine(request)
    context = {"preferred_genre": preferred_genre} if preferred_genre else {}
    try:
        items = engine.recommend_by_movie(movie_id, top_n=top_n, ab_group=ab_group, context=context)
    except MovieNotFoundError:
        raise HTTPException(status_code=404, detail=f"Movie {movie_id} not found") from None
    source = engine.get_movie(movie_id)
    return {
        "source": source,
        "ab_group": ab_group,
        "strategy": "content+cf",
        "recommendations": [item.to_dict() for item in items],
    }


@app.get("/search")
def search(
    request: Request,
    q: str = Query(..., min_length=1),
    top_n: int = Query(default=10, ge=1, le=50),
    ab_group: str = Query(default="A", pattern="^[AB]$"),
    preferred_genre: str | None = Query(default=None),
) -> dict[str, Any]:
    engine = get_engine(request)
    context = {"preferred_genre": preferred_genre} if preferred_genre else {}
    items = engine.recommend_by_query(q, top_n=top_n, ab_group=ab_group, context=context)
    return {
        "query": q,
        "ab_group": ab_group,
        "strategy": "content",
        "recommendations": [item.to_dict() for item in items],
    }


@app.post("/events")
def publish_event(event: EventRequest, request: Request) -> dict[str, Any]:
    if event.event_type != "search" and event.movie_id is None:
        raise HTTPException(status_code=422, detail="movie_id is required for view/like events")
    if event.event_type == "search" and not event.query:
        raise HTTPException(status_code=422, detail="query is required for search events")

    event_id = f"evt-{uuid.uuid4().hex[:12]}"
    payload = {
        "event_id": event_id,
        "event_time": to_iso(utc_now()),
        "user_id": event.user_id,
        "event_type": event.event_type,
        "movie_id": event.movie_id,
        "query": event.query,
        "ab_group": event.ab_group,
        "context": event.context or {},
    }
    publish_json(request.app.state.producer, SETTINGS.user_events_topic, event.user_id, payload)
    logger.info("Published event %s from API", event_id)
    return {"status": "accepted", "event_id": event_id, "published_at": iso_now()}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("api.main:app", host=SETTINGS.api_host, port=SETTINGS.api_port, reload=False)

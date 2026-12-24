"""Гибридный рекомендатель: TF-IDF (контент) + item-item CF + контекст.

CF строится по синтетическим неявным взаимодействиям пользователей,
так как в исходном CSV TMDB есть только фильмы, но нет истории пользователей.
"""
from __future__ import annotations

import math
import time
from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
from scipy.sparse import csr_matrix
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity


class MovieNotFoundError(KeyError):
    pass


def load_movies_df(path: str) -> pd.DataFrame:
    df = pd.read_csv(path, encoding="utf-8", on_bad_lines="skip")
    required = ["id", "title", "genre", "original_language", "overview", "popularity", "release_date", "vote_average", "vote_count"]
    for column in required:
        if column not in df.columns:
            df[column] = ""

    df["id"] = pd.to_numeric(df["id"], errors="coerce").fillna(0).astype(int)
    df = df[df["id"] > 0].drop_duplicates(subset=["id"]).reset_index(drop=True)
    df["title"] = df["title"].fillna("").astype(str).str.strip()
    df["genre"] = df["genre"].fillna("").astype(str)
    df["genres"] = df["genre"].apply(lambda value: [g.strip() for g in value.split(",") if g.strip()])
    df["original_language"] = df["original_language"].fillna("unknown").astype(str).str.strip()
    df["overview"] = (
        df["overview"]
        .fillna("")
        .astype(str)
        .str.replace("\ufffd", " ", regex=False)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
    )
    df["release_date_parsed"] = pd.to_datetime(df["release_date"], errors="coerce", format="mixed")
    df["release_year"] = df["release_date_parsed"].dt.year.fillna(0).astype(int)
    df["release_date"] = df["release_date_parsed"].dt.strftime("%Y-%m-%d").fillna("")
    df["vote_average"] = pd.to_numeric(df["vote_average"], errors="coerce").fillna(0.0).astype(float)
    df["vote_count"] = pd.to_numeric(df["vote_count"], errors="coerce").fillna(0).astype(int)
    df["popularity"] = pd.to_numeric(df["popularity"], errors="coerce").fillna(0.0).astype(float)

    # Текст для TF-IDF: название, жанры, описание, язык и десятилетие.
    df["decade"] = (df["release_year"] // 10 * 10).astype(str)
    df["text"] = (
        df["title"]
        + " "
        + df["genres"].apply(lambda genres: " ".join(genres))
        + " "
        + df["overview"].str.slice(0, 800)
        + " "
        + df["original_language"]
        + " "
        + df["decade"]
    )
    return df


def movie_record(row: pd.Series) -> dict[str, Any]:
    return {
        "movie_id": int(row["id"]),
        "title": str(row["title"]),
        "genres": list(row["genres"]),
        "original_language": str(row["original_language"]),
        "overview": str(row["overview"]),
        "popularity": float(row["popularity"]),
        "release_date": str(row["release_date"]),
        "release_year": int(row["release_year"]),
        "vote_average": float(row["vote_average"]),
        "vote_count": int(row["vote_count"]),
    }


@dataclass
class Recommendation:
    movie_id: int
    title: str
    genres: list[str]
    release_year: int
    vote_average: float
    popularity: float
    score: float
    content_score: float
    cf_score: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "movie_id": self.movie_id,
            "title": self.title,
            "genres": self.genres,
            "release_year": self.release_year,
            "vote_average": round(self.vote_average, 2),
            "popularity": round(self.popularity, 2),
            "score": round(self.score, 4),
            "content_score": round(self.content_score, 4),
            "cf_score": round(self.cf_score, 4),
        }


class RecommendationEngine:
    """Гибридный рекомендатель для 10K фильмов TMDB."""

    ENGINE_VERSION = "tmdb-hybrid-tfidf-cf-v1"

    def __init__(
        self,
        csv_path: str,
        *,
        n_users: int = 300,
        seed: int = 42,
        top_n: int = 10,
        min_df: int = 2,
    ) -> None:
        started = time.perf_counter()
        self.csv_path = csv_path
        self.top_n = top_n
        self.n_users = n_users
        self.seed = seed

        self.df = load_movies_df(csv_path)
        if self.df.empty:
            raise ValueError(f"No movies loaded from {csv_path}")

        self.id_to_index = {int(movie_id): index for index, movie_id in enumerate(self.df["id"].tolist())}
        self.index_to_id = {index: int(movie_id) for index, movie_id in enumerate(self.df["id"].tolist())}
        self.genres = self.df["genres"].tolist()

        self.popularity_norm = self._normalize(self.df["popularity"].to_numpy(dtype=float))
        self.rating_norm = np.clip(self.df["vote_average"].to_numpy(dtype=float) / 10.0, 0.0, 1.0)
        self.quality_score = 0.6 * self.rating_norm + 0.4 * self.popularity_norm

        self.vectorizer = TfidfVectorizer(
            stop_words="english",
            max_features=15_000,
            ngram_range=(1, 1),
            min_df=min_df,
            sublinear_tf=True,
        )
        self.tfidf_matrix = self.vectorizer.fit_transform(self.df["text"].tolist())

        self.item_similarity = self._build_item_similarity(n_users=n_users, seed=seed)
        self.interactions_count = int(self._interactions_count)
        self.users_count = int(self._users_count)
        self.build_time_ms = (time.perf_counter() - started) * 1000.0

    @staticmethod
    def _normalize(values: np.ndarray) -> np.ndarray:
        if values.size == 0:
            return values
        minimum = float(values.min())
        maximum = float(values.max())
        if math.isclose(minimum, maximum):
            return np.zeros_like(values)
        return (values - minimum) / (maximum - minimum)

    def _build_item_similarity(self, *, n_users: int, seed: int) -> csr_matrix:
        rng = np.random.default_rng(seed)
        n_movies = len(self.df)
        n_users = max(2, min(int(n_users), 2000))
        n_items_per_user = min(30, max(2, n_movies // max(n_users, 1)))

        all_genres = sorted({genre for genres in self.genres for genre in genres})
        if not all_genres:
            self._users_count = 0
            self._interactions_count = 0
            return csr_matrix((n_movies, n_movies), dtype=np.float32)
        genre_index = {genre: idx for idx, genre in enumerate(all_genres)}
        genre_matrix = np.zeros((n_movies, len(all_genres)), dtype=np.float32)
        for movie_idx, genres in enumerate(self.genres):
            for genre in genres:
                genre_matrix[movie_idx, genre_index[genre]] = 1.0

        rows: list[int] = []
        cols: list[int] = []
        data: list[float] = []
        for user_idx in range(n_users):
            favorite = rng.choice(all_genres, size=min(len(all_genres), rng.integers(2, 4)), replace=False)
            favorite_mask = np.isin(all_genres, favorite).astype(np.float32)
            genre_match = genre_matrix @ favorite_mask  # (n_movies,)
            weights = (1.0 + 2.5 * genre_match) * (0.5 + self.popularity_norm) * (0.5 + self.rating_norm)
            weights = np.maximum(weights, 1e-6)
            probabilities = weights / weights.sum()
            selected = rng.choice(n_movies, size=n_items_per_user, replace=False, p=probabilities)
            rows.extend([user_idx] * len(selected))
            cols.extend(int(item) for item in selected)
            data.extend([1.0] * len(selected))

        self._users_count = n_users
        self._interactions_count = len(rows)
        if not rows:
            return csr_matrix((n_movies, n_movies), dtype=np.float32)

        interactions = csr_matrix((data, (rows, cols)), shape=(n_users, n_movies), dtype=np.float32)
        item_norms = np.sqrt(np.asarray(interactions.multiply(interactions).sum(axis=0)).ravel())
        inverse = 1.0 / np.maximum(item_norms, 1e-9)
        normalized = interactions.multiply(inverse.reshape(1, -1))
        item_similarity = (normalized.T @ normalized).tocsr()
        item_similarity.setdiag(0.0)
        item_similarity.eliminate_zeros()
        return item_similarity.astype(np.float32)

    def _content_scores(self, query_vector) -> np.ndarray:
        return np.clip(cosine_similarity(query_vector, self.tfidf_matrix).ravel(), 0.0, 1.0)

    def _cf_scores(self, movie_index: int) -> np.ndarray:
        row = self.item_similarity.getrow(movie_index)
        if row.nnz == 0:
            return np.zeros(len(self.df), dtype=np.float32)
        return np.clip(row.toarray().ravel(), 0.0, 1.0)

    def _hybrid_scores(
        self,
        content_scores: np.ndarray,
        cf_scores: np.ndarray | None,
        *,
        ab_group: str,
        context: dict[str, Any] | None,
    ) -> np.ndarray:
        if ab_group.upper() == "B":
            content_weight, cf_weight = 0.50, 0.40
        else:
            content_weight, cf_weight = 0.75, 0.15

        if cf_scores is None or float(cf_scores.max()) <= 0.0:
            scores = content_scores.astype(np.float32).copy()
        else:
            scores = content_weight * content_scores + cf_weight * cf_scores

        scores = scores + 0.10 * self.quality_score

        preferred_genre = (context or {}).get("preferred_genre")
        if preferred_genre:
            boost = np.fromiter(
                (1.0 if preferred_genre in genres else 0.0 for genres in self.genres),
                dtype=np.float32,
                count=len(self.genres),
            )
            scores = scores + 0.05 * boost

        return np.clip(scores, 0.0, 1.0)

    def _top_indices(self, scores: np.ndarray, top_n: int, *, exclude_index: int | None = None) -> list[int]:
        scores = scores.copy()
        if exclude_index is not None:
            scores[exclude_index] = -np.inf
        top_n = max(1, min(top_n, len(scores) - (1 if exclude_index is not None else 0)))
        candidates = np.argpartition(-scores, top_n - 1)[:top_n]
        candidates = candidates[np.argsort(-scores[candidates])]
        return [int(index) for index in candidates if np.isfinite(scores[index])]

    def _to_recommendations(
        self,
        indices: list[int],
        scores: np.ndarray,
        content_scores: np.ndarray,
        cf_scores: np.ndarray | None,
    ) -> list[Recommendation]:
        result: list[Recommendation] = []
        for index in indices:
            row = self.df.iloc[index]
            result.append(
                Recommendation(
                    movie_id=int(row["id"]),
                    title=str(row["title"]),
                    genres=list(row["genres"]),
                    release_year=int(row["release_year"]),
                    vote_average=float(row["vote_average"]),
                    popularity=float(row["popularity"]),
                    score=float(scores[index]),
                    content_score=float(content_scores[index]),
                    cf_score=float(cf_scores[index]) if cf_scores is not None else 0.0,
                )
            )
        return result

    def recommend_by_movie(
        self,
        movie_id: int,
        *,
        top_n: int | None = None,
        ab_group: str = "A",
        context: dict[str, Any] | None = None,
    ) -> list[Recommendation]:
        movie_index = self.id_to_index.get(int(movie_id))
        if movie_index is None:
            raise MovieNotFoundError(f"Movie {movie_id} not found")
        top_n = top_n or self.top_n
        content_scores = self._content_scores(self.tfidf_matrix[movie_index])
        cf_scores = self._cf_scores(movie_index)
        scores = self._hybrid_scores(content_scores, cf_scores, ab_group=ab_group, context=context)
        indices = self._top_indices(scores, top_n, exclude_index=movie_index)
        return self._to_recommendations(indices, scores, content_scores, cf_scores)

    def recommend_by_query(
        self,
        query: str,
        *,
        top_n: int | None = None,
        ab_group: str = "A",
        context: dict[str, Any] | None = None,
    ) -> list[Recommendation]:
        top_n = top_n or self.top_n
        if not query.strip():
            return []
        query_vector = self.vectorizer.transform([query])
        content_scores = self._content_scores(query_vector)
        scores = self._hybrid_scores(content_scores, None, ab_group=ab_group, context=context)
        indices = self._top_indices(scores, top_n)
        return self._to_recommendations(indices, scores, content_scores, None)

    def get_movie(self, movie_id: int) -> dict[str, Any] | None:
        index = self.id_to_index.get(int(movie_id))
        if index is None:
            return None
        return movie_record(self.df.iloc[index])

    def stats(self) -> dict[str, Any]:
        return {
            "engine_version": self.ENGINE_VERSION,
            "movies": int(len(self.df)),
            "users_for_cf": self.users_count,
            "interactions_for_cf": self.interactions_count,
            "tfidf_features": int(self.tfidf_matrix.shape[1]),
            "build_time_ms": round(self.build_time_ms, 1),
            "top_n_default": self.top_n,
        }

"""Тесты рекомендательного движка на маленьком наборе фильмов."""
from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from recommender.engine import MovieNotFoundError, RecommendationEngine

MOVIES = [
    [1, "Space Adventure", "Science Fiction,Adventure", "en", "A crew travels through space to a distant planet.", 100.0, "2020-01-01", 8.5, 1000],
    [2, "Space War", "Science Fiction,Action", "en", "Space soldiers fight an alien fleet in deep space.", 90.0, "2021-01-01", 8.0, 900],
    [3, "Romantic Summer", "Romance,Comedy", "en", "A romantic comedy about love in a small town.", 70.0, "2019-01-01", 7.0, 500],
    [4, "Romantic Winter", "Romance,Drama", "fr", "A romantic drama about love and loss in winter.", 60.0, "2018-01-01", 7.5, 400],
    [5, "Horror Night", "Horror,Thriller", "en", "A horror night in a haunted house.", 80.0, "2022-01-01", 6.5, 700],
    [6, "Horror Ghost", "Horror,Mystery", "en", "A ghost haunts an old hotel at night.", 75.0, "2023-01-01", 6.8, 650],
    [7, "Action Car", "Action,Thriller", "en", "A car chase through the city.", 85.0, "2017-01-01", 7.2, 800],
    [8, "Action Heist", "Action,Crime", "en", "A heist crew plans a bank robbery.", 95.0, "2016-01-01", 7.8, 850],
]


def create_csv() -> str:
    handle = tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, encoding="utf-8", newline="")
    writer = csv.writer(handle)
    writer.writerow(["id", "title", "genre", "original_language", "overview", "popularity", "release_date", "vote_average", "vote_count"])
    writer.writerows(MOVIES)
    handle.close()
    return handle.name


class EngineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.csv_path = create_csv()
        cls.engine = RecommendationEngine(cls.csv_path, n_users=8, seed=7, top_n=3, min_df=1)

    @classmethod
    def tearDownClass(cls) -> None:
        Path(cls.csv_path).unlink(missing_ok=True)

    def test_dataset_loaded(self) -> None:
        stats = self.engine.stats()
        self.assertEqual(stats["movies"], len(MOVIES))
        self.assertGreater(stats["tfidf_features"], 0)

    def test_recommend_by_movie(self) -> None:
        items = self.engine.recommend_by_movie(1, top_n=3)
        self.assertEqual(len(items), 3)
        self.assertNotIn(1, [item.movie_id for item in items])
        self.assertGreaterEqual(items[0].score, items[-1].score)

    def test_similar_movie_is_space(self) -> None:
        items = self.engine.recommend_by_movie(1, top_n=1)
        self.assertEqual(items[0].movie_id, 2)

    def test_recommend_by_query(self) -> None:
        items = self.engine.recommend_by_query("space adventure", top_n=3)
        self.assertEqual(len(items), 3)
        self.assertIn(1, [item.movie_id for item in items])

    def test_ab_groups(self) -> None:
        group_a = self.engine.recommend_by_movie(3, top_n=3, ab_group="A")
        group_b = self.engine.recommend_by_movie(3, top_n=3, ab_group="B")
        self.assertEqual(len(group_a), 3)
        self.assertEqual(len(group_b), 3)

    def test_get_movie(self) -> None:
        movie = self.engine.get_movie(1)
        self.assertIsNotNone(movie)
        self.assertEqual(movie["title"], "Space Adventure")
        self.assertIsNone(self.engine.get_movie(999999))

    def test_unknown_movie(self) -> None:
        with self.assertRaises(MovieNotFoundError):
            self.engine.recommend_by_movie(999999)


if __name__ == "__main__":
    unittest.main()

import unittest

from etl.loader import normalize_movie, normalize_event, normalize_rec


class TestEtl(unittest.TestCase):
    def test_movie(self):
        row = normalize_movie({"movie_id": "278", "title": "Shawshank",
                               "release_year": "1994", "vote_average": "8.7"})
        self.assertEqual(row[0], 278)
        self.assertEqual(row[4], 1994)

    def test_event(self):
        row = normalize_event({"event_id": "e1", "user_id": "u1",
                               "event_type": "view", "movie_id": "278", "hour": "21"})
        self.assertEqual(row[0], "e1")
        self.assertEqual(row[3], 278)
        self.assertEqual(row[6], 21)

    def test_rec(self):
        row = normalize_rec({"recommendation_id": "r1", "source_movie_id": "278",
                             "engine_latency_ms": "12.5", "n_recommendations": "10"})
        self.assertEqual(row[0], "r1")
        self.assertEqual(row[3], 278)
        self.assertEqual(row[6], 12.5)
        self.assertEqual(row[7], 10)


if __name__ == "__main__":
    unittest.main()

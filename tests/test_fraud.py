import unittest
from datetime import datetime, timezone

from fraud.detector import UserState, detect


class DummyModel:
    def predict_proba(self, x):
        return [[0.0, 0.0]]


def txn(**kw):
    base = {
        "txn_id": "t1", "user_id": "u1",
        "ts": datetime.now(timezone.utc).isoformat(),
        "amount": 100.0, "country": "BR", "user_country": "BR",
        "device_id": "d1", "card_id": "c1", "account_age_days": 100,
    }
    base.update(kw)
    return base


class TestFraud(unittest.TestCase):
    def setUp(self):
        self.model = DummyModel()
        self.st = UserState()

    def test_large_amount(self):
        reasons, _, _ = detect(txn(amount=1300), self.st, self.model)
        self.assertIn("large_amount", reasons)

    def test_many_attempts(self):
        for _ in range(5):
            detect(txn(), self.st, self.model)
        reasons, _, _ = detect(txn(), self.st, self.model)
        self.assertIn("many_attempts", reasons)

    def test_new_device(self):
        reasons, _, _ = detect(txn(device_id="new", account_age_days=1), self.st, self.model)
        self.assertIn("new_device", reasons)

    def test_country_mismatch(self):
        reasons, _, _ = detect(txn(country="DE"), self.st, self.model)
        self.assertIn("country_mismatch", reasons)

    def test_many_cards(self):
        for i in range(4):
            reasons, _, _ = detect(txn(card_id=f"c{i}"), self.st, self.model)
        self.assertIn("many_cards", reasons)

    def test_clean_transaction(self):
        reasons, _, _ = detect(txn(), self.st, self.model)
        self.assertEqual(reasons, [])


if __name__ == "__main__":
    unittest.main()

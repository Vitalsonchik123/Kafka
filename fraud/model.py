"""Часть 3. Обучение LogisticRegression на синтетике, сохранение в /state."""
import os

import joblib
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import confusion_matrix

from common import config, state

N_TRAIN = 2400
N_TEST = 600
SEED = 42


def make_dataset(n: int, rng: np.random.Generator):
    """Синтетика с ПЕРЕКРЫВАЮЩИМИСЯ диапазонами: классы не разделимы тривиально,
    модель ошибается — метрики правдоподобны."""
    rows, labels = [], []
    for _ in range(n):
        fraud = rng.random() < 0.25
        if fraud:
            amount = rng.uniform(800, 5000)
            attempts = rng.integers(3, 12)
            cards = rng.integers(2, 8)
            new_device = int(rng.random() < 0.7)
            mismatch = int(rng.random() < 0.6)
            age = int(rng.integers(0, 60))
        else:
            amount = rng.uniform(10, 2000)
            attempts = rng.integers(1, 8)
            cards = rng.integers(1, 6)
            new_device = int(rng.random() < 0.2)
            mismatch = int(rng.random() < 0.2)
            age = int(rng.integers(1, 900))
        rows.append([amount / 5000, attempts / 12, cards / 8,
                     new_device, mismatch, age / 900])
        labels.append(int(fraud))
    return np.array(rows), np.array(labels)


def run() -> None:
    rng = np.random.default_rng(SEED)
    Xtr, ytr = make_dataset(N_TRAIN, rng)
    Xte, yte = make_dataset(N_TEST, rng)
    model = LogisticRegression(max_iter=1000).fit(Xtr, ytr)
    proba = model.predict_proba(Xte)[:, 1]
    pred = (proba >= 0.5).astype(int)
    tn, fp, fn, tp = confusion_matrix(yte, pred).ravel()
    report = {
        "train": N_TRAIN, "test": N_TEST, "threshold": 0.5,
        "tp": int(tp), "tn": int(tn), "fp": int(fp), "fn": int(fn),
        "precision": round(tp / (tp + fp), 3) if tp + fp else 0.0,
        "recall": round(tp / (tp + fn), 3) if tp + fn else 0.0,
    }
    state.save("fraud-model-report.json", report)
    joblib.dump(model, config.FRAUD_MODEL_PATH)
    print("[fraud-model] сохранён:", config.FRAUD_MODEL_PATH, report)


def load_model():
    if not os.path.exists(config.FRAUD_MODEL_PATH):
        run()
    return joblib.load(config.FRAUD_MODEL_PATH)


if __name__ == "__main__":
    run()

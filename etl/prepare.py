"""Часть 5. Подготовка NDJSON для Kafka Connect."""
import csv
import json
import os

from common import config

DUMP_DIR = "data/dump"


def run() -> None:
    os.makedirs(DUMP_DIR, exist_ok=True)

    # Конвертация фильмов в NDJSON
    src = config.MOVIES_CSV
    out = os.path.join(DUMP_DIR, "movies.ndjson")
    if os.path.exists(src):
        with open(src, newline="", encoding="utf-8") as fin, \
             open(out, "w", encoding="utf-8") as fout:
            for row in csv.DictReader(fin):
                fout.write(json.dumps({
                    "movie_id": row.get("id", "0"),
                    "title": row.get("title", ""),
                    "genres": row.get("genre", ""),
                    "original_language": row.get("original_language", ""),
                    "release_year": (row.get("release_date") or "")[:4],
                    "vote_average": row.get("vote_average", "0"),
                    "popularity": row.get("popularity", "0"),
                }, ensure_ascii=False) + "\n")
        print(f"[prepare] {out}: {sum(1 for _ in open(out))} строк")

    # Пустые файлы для events и recommendations
    for fname in ["events.ndjson", "recommendations.ndjson"]:
        fpath = os.path.join(DUMP_DIR, fname)
        if not os.path.exists(fpath):
            open(fpath, "a", encoding="utf-8").close()
            print(f"[prepare] создан пустой {fpath}")

    print("[prepare] готово")


if __name__ == "__main__":
    run()

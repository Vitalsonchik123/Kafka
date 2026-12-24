"""Часть 5. Дамп фильмов в NDJSON."""
import csv
import json
import os

from common import config

DUMP_DIR = "data/dump"


def run() -> None:
    os.makedirs(DUMP_DIR, exist_ok=True)
    src = config.MOVIES_CSV
    out = os.path.join(DUMP_DIR, "movies.ndjson")
    if not os.path.exists(src):
        print(f"[movies-dumper] файл не найден: {src}")
        return
    n = 0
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
            n += 1
    print(f"[movies-dumper] {out}: {n} строк")


if __name__ == "__main__":
    run()

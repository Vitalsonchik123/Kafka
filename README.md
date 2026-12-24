# Kafka Movie Recommendation — рекомендательная система по TMDB

**Тема:** платформа рекомендаций фильмов в реальном времени.  
**Датасет:** `top10K-TMDB-movies.csv` (10 000 фильмов TMDB).

Проект показывает полный поток:

```text
CSV TMDB ──► Kafka: movies
                    │
Пользовательские ──► Kafka: user-events ──► Recommender ──► Kafka: recommendations
события (view/like/search)                     │
                                               ├─ TF-IDF (контент)
                                               ├─ item-item CF
                                               └─ контекст + A/B
                                                         │
                                                         ▼
                                              FastAPI /recommendations
```

---

## 1. Что реализовано

- Загрузка каталога TMDB в Kafka-топик `movies`.
- Генератор пользовательских событий `view` / `like` / `search` в `user-events`.
- Потоковый рекомендатель:
  - content-based TF-IDF по названию, жанрам, описанию, языку и десятилетию;
  - item-item collaborative filtering по синтетическим неявным взаимодействиям;
  - гибридный score + учёт контекста;
  - A/B-группы с разными весами контента и CF.
- Публикация рекомендаций в `recommendations`.
- REST API на FastAPI:
  - рекомендации по фильму;
  - поиск по тексту;
  - карточка фильма;
  - публикация пользовательского события.
- Kafka UI, DLQ-топик, Docker Compose, тесты, README и отчёт.

---

## 2. Датасет

Файл: `data/top10K-TMDB-movies.csv`

| Поле | Описание |
|---|---|
| `id` | TMDB ID фильма |
| `title` | название |
| `genre` | жанры через запятую |
| `original_language` | язык |
| `overview` | описание |
| `popularity` | популярность |
| `release_date` | дата выхода |
| `vote_average` | средний рейтинг |
| `vote_count` | число голосов |

Факты по датасету:

- **10 000** фильмов;
- **7 810** фильмов на английском;
- самые частые жанры: Drama (4 542), Comedy (3 714), Thriller (2 663), Action (2 213), Romance (1 680);
- 13 фильмов без описания — обрабатываются как пустой текст.

---

## 3. Модель рекомендаций

### 3.1. Content-based

`TfidfVectorizer` по тексту:

```text
title + genres + overview[:800] + original_language + decade
```

Параметры:

- `max_features=15000`;
- `min_df=2`;
- `stop_words="english"`;
- `sublinear_tf=True`.

Сходство — косинус между TF-IDF-векторами.

### 3.2. Collaborative filtering

В CSV есть только фильмы, но нет истории пользователей. Поэтому для демонстрации CF строятся **синтетические неявные взаимодействия**:

- 300 виртуальных пользователей;
- у каждого 2–3 любимых жанра;
- каждому подбирается 30 фильмов с весами по жанру, популярности и рейтингу;
- строится разреженная матрица `users × movies`;
- item-item сходство считается как косинус между столбцами.

В реальной системе на этом месте была бы история просмотров/лайков/покупок.

### 3.3. Гибридный score

```text
score = w_content * content_score
      + w_cf      * cf_score
      + 0.10      * quality_score
      + 0.05      * context_genre_boost
```

`quality_score = 0.6 * vote_average/10 + 0.4 * popularity_norm`.

### 3.4. A/B-тестирование

| Группа | `w_content` | `w_cf` | Идея |
|---|---|---|---|
| A | 0.75 | 0.15 | больше контента |
| B | 0.50 | 0.40 | больше collaborative filtering |

Группа приходит в событии (`ab_group`) и влияет на итоговый ranking.

### 3.5. Контекст

В событии передаётся:

```json
{
  "device": "mobile",
  "hour": 21,
  "preferred_genre": "Comedy"
}
```

Если `preferred_genre` совпадает с жанром фильма, рекомендация получает небольшой буст.

---

## 4. Kafka-топики

| Топик | Партиции | Назначение |
|---|---|---|
| `movies` | 3 | каталог фильмов |
| `user-events` | 3 | события пользователей |
| `recommendations` | 3 | готовые рекомендации |
| `recommendations-dlq` | 1 | ошибки обработки |

Топики создаются идемпотентно из Python через `AdminClient` при старте сервисов — отдельный one-shot `init-topics` контейнер не нужен.

---

## 5. Схемы сообщений

### Фильм (`movies`)

```json
{
  "movie_id": 278,
  "title": "The Shawshank Redemption",
  "genres": ["Drama", "Crime"],
  "original_language": "en",
  "overview": "Framed in the 1940s...",
  "popularity": 94.075,
  "release_date": "1994-09-23",
  "release_year": 1994,
  "vote_average": 8.7,
  "vote_count": 21862
}
```

### Пользовательское событие (`user-events`)

```json
{
  "event_id": "evt-1a2b3c4d5e6f",
  "event_time": "2026-12-11T12:00:00Z",
  "user_id": "u0001",
  "event_type": "view",
  "movie_id": 278,
  "query": null,
  "ab_group": "A",
  "context": {
    "device": "mobile",
    "hour": 21,
    "preferred_genre": "Drama"
  }
}
```

### Рекомендация (`recommendations`)

```json
{
  "recommendation_id": "rec-...",
  "event_id": "evt-...",
  "user_id": "u0001",
  "event_type": "view",
  "source_movie_id": 278,
  "ab_group": "A",
  "strategy": "content+cf",
  "engine_latency_ms": 8.4,
  "end_to_end_latency_ms": 42.1,
  "recommendations": [
    {
      "movie_id": 13,
      "title": "Forrest Gump",
      "genres": ["Comedy", "Drama", "Romance"],
      "release_year": 1994,
      "vote_average": 8.5,
      "popularity": 80.1,
      "score": 0.71,
      "content_score": 0.62,
      "cf_score": 0.84
    }
  ]
}
```

---

## 6. REST API

После запуска: `http://localhost:8000`

| Метод | Endpoint | Назначение |
|---|---|---|
| GET | `/health` | статус и статистика движка |
| GET | `/stats` | фильмы, CF-пользователи, признаки |
| GET | `/movies/{movie_id}` | карточка фильма |
| GET | `/recommendations/{movie_id}?top_n=10&ab_group=A` | рекомендации по фильму |
| GET | `/search?q=space&top_n=10&ab_group=B` | поиск и рекомендации по тексту |
| POST | `/events` | отправить пользовательское событие в Kafka |

Примеры:

```bash
curl "http://localhost:8000/health"

curl "http://localhost:8000/recommendations/278?top_n=5&ab_group=A"

curl "http://localhost:8000/search?q=space%20adventure&top_n=5"

curl -X POST "http://localhost:8000/events" \
  -H "Content-Type: application/json" \
  -d '{"user_id":"u0001","movie_id":278,"event_type":"like","ab_group":"B","context":{"device":"mobile","preferred_genre":"Drama"}}'
```

Swagger: `http://localhost:8000/docs`.

---

## 7. Запуск

```bash
cd kafka-movie-recommendation
docker compose up --build -d
```

Kafka UI: `http://localhost:8081`  
API: `http://localhost:8000`  
Swagger: `http://localhost:8000/docs`

Логи:

```bash
docker compose logs -f recommender event-generator recommendation-api
```

Остановка:

```bash
docker compose down
```

Полная очистка:

```bash
docker compose down -v
```

### Результаты проверки

После запуска движок строит индекс за **2.3–3.8 с**:

```json
{
  "movies": 10000,
  "users_for_cf": 300,
  "interactions_for_cf": 9000,
  "tfidf_features": 15000,
  "build_time_ms": 2811.5
}
```

Каталог из 10 000 фильмов публикуется в Kafka примерно за **17 с** (`movie-producer`, ~570–1000 фильмов/с).

Задержка генерации рекомендаций:

| Метрика | Значение |
|---|---|
| `engine_p95_ms` | **12–22 мс** |
| Требование | **< 100 мс** |
| end-to-end после прогрева | **~16 мс** на событие |

В первые секунды после старта возможен всплеск end-to-end latency из-за обработки событий, накопившихся до готовности индекса; на engine latency это не влияет.

Пример поиска:

```bash
curl "http://localhost:8000/search?q=space%20adventure&top_n=5&ab_group=B"
```

```json
{
  "query": "space adventure",
  "strategy": "content",
  "recommendations": [
    {"movie_id": 11802, "title": "Space Chimps", "score": 0.445},
    {"movie_id": 192577, "title": "Space Pirate Captain Harlock", "score": 0.4317},
    {"movie_id": 365942, "title": "The Space Between Us", "score": 0.4127},
    {"movie_id": 2157, "title": "Lost in Space", "score": 0.3595},
    {"movie_id": 6795, "title": "Zathura: A Space Adventure", "score": 0.3591}
  ]
}
```

---

## 8. Локальный запуск без Docker

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Kafka только
docker compose up -d kafka

export KAFKA_BOOTSTRAP_SERVERS=localhost:29093
export MOVIES_CSV=data/top10K-TMDB-movies.csv

python -m producer.movie_producer --no-sleep
python -m producer.event_generator
python -m consumer.recommendation_consumer
uvicorn api.main:app --host 0.0.0.0 --port 8000
```

---

## 9. Тесты

```bash
docker compose run --rm --no-deps recommender python -m unittest discover -s tests -v
```

Или:

```bash
make test
```

Проверяется:

- загрузка датасета;
- рекомендации по фильму;
- исключение исходного фильма;
- поиск по тексту;
- A/B-группы;
- получение карточки фильма;
- ошибка для неизвестного `movie_id`.

---

## 10. Структура проекта

```text
kafka-movie-recommendation/
├── api/
│   └── main.py                 # FastAPI
├── common/
│   ├── config.py
│   ├── kafka_utils.py          # producer/consumer + ensure_topics
│   └── time_utils.py
├── consumer/
│   └── recommendation_consumer.py
├── data/
│   └── top10K-TMDB-movies.csv
├── producer/
│   ├── movie_producer.py
│   └── event_generator.py
├── recommender/
│   └── engine.py               # TF-IDF + CF + A/B + контекст
├── tests/
│   └── test_engine.py
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── .env.example
├── Makefile
├── README.md
└── REPORT.md
```

---

## 11. Соответствие требованиям части «Рекомендательная система»

| Требование | Реализация |
|---|---|
| Топики для пользовательских событий | `user-events` |
| Сбор пользовательских взаимодействий | генератор + `POST /events` |
| Обработка событий в реальном времени | consumer `user-events` → `recommendations` |
| Алгоритмы рекомендаций | TF-IDF content-based + item-item CF |
| Collaborative filtering | синтетическая матрица пользователь–фильм, item-item cosine |
| Учёт контекстной информации | `preferred_genre`, `device`, `hour` |
| Генерация рекомендаций < 100 мс | engine latency измеряется в каждом событии |
| A/B-тестирование | группы A/B с разными весами content/CF |
| API для выдачи рекомендаций | FastAPI `/recommendations`, `/search` |

---

## 12. Ограничения и возможные улучшения

- В датасете нет реальной истории пользователей, поэтому CF обучается на синтетических взаимодействиях. Для production нужна реальная история просмотров/лайков.
- Можно добавить ALS/implicit matrix factorization вместо item-item cosine.
- Можно хранить рекомендации и события в ClickHouse и построить Grafana-дашборд.
- Можно добавить online-learning: обновлять CF-матрицу по мере накопления событий.
- Можно добавить кэш рекомендаций и батчинг для снижения latency.
# Kafka

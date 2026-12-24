# Отчёт: рекомендательная система фильмов на Kafka

**Тема:** платформа рекомендаций в реальном времени.  
**Датасет:** TMDB Top 10K Movies (`top10K-TMDB-movies.csv`).  
**Стек:** Apache Kafka 3.7, Python 3.11, scikit-learn, FastAPI, Docker Compose, Kafka UI.

---

## 1. Цель и задачи

Цель — построить рекомендательную систему, которая принимает пользовательские события из Kafka, в реальном времени формирует рекомендации и отдаёт их через API.

Задачи:

1. Создать топики для пользовательских событий.
2. Реализовать сбор пользовательских взаимодействий.
3. Настроить обработку событий в реальном времени.
4. Реализовать алгоритм рекомендаций.
5. Создать API для выдачи рекомендаций.
6. Обеспечить задержку генерации < 100 мс.
7. Поддержать collaborative filtering, контекст и A/B-тестирование.

---

## 2. Данные

Датасет содержит 10 000 фильмов:

| Поле | Смысл |
|---|---|
| `id` | TMDB ID |
| `title` | название |
| `genre` | жанры |
| `original_language` | язык |
| `overview` | описание |
| `popularity` | популярность |
| `release_date` | дата выхода |
| `vote_average` | рейтинг |
| `vote_count` | число голосов |

Статистика:

- 10 000 фильмов;
- 7 810 англоязычных;
- топ-жанры: Drama, Comedy, Thriller, Action, Romance.

---

## 3. Архитектура

```text
CSV TMDB
   │ movie-producer
   ▼
Kafka: movies

event-generator / API
   │
   ▼
Kafka: user-events
   │
   ▼
recommender (TF-IDF + item-item CF + контекст + A/B)
   │
   ▼
Kafka: recommendations
   │
   ▼
FastAPI /recommendations, /search
```

Сервисы:

- `movie-producer` — публикует каталог фильмов;
- `event-generator` — генерирует `view/like/search`;
- `recommender` — потоковый рекомендатель;
- `recommendation-api` — REST API;
- `kafka-ui` — веб-интерфейс Kafka.

Топики:

- `movies` — 3 партиции;
- `user-events` — 3 партиции;
- `recommendations` — 3 партиции;
- `recommendations-dlq` — 1 партиция.

---

## 4. Алгоритм рекомендаций

### Content-based

TF-IDF по тексту:

```text
title + genres + overview + original_language + decade
```

Сходство — косинус между векторами.

### Collaborative filtering

Так как в датасете нет истории пользователей, строятся синтетические неявные взаимодействия:

- 300 пользователей;
- 2–3 любимых жанра;
- 30 фильмов на пользователя;
- матрица `users × movies`;
- item-item cosine similarity.

### Гибрид

```text
score = w_content * content_score + w_cf * cf_score
      + 0.10 * quality_score
      + 0.05 * context_genre_boost
```

`quality_score = 0.6 * vote_average/10 + 0.4 * popularity_norm`.

### A/B

| Группа | content | CF |
|---|---|---|
| A | 0.75 | 0.15 |
| B | 0.50 | 0.40 |

### Контекст

Учитывается `preferred_genre` из события; при совпадении жанра рекомендация получает буст.

---

## 5. API

| Метод | Endpoint |
|---|---|
| GET | `/health` |
| GET | `/stats` |
| GET | `/movies/{movie_id}` |
| GET | `/recommendations/{movie_id}?top_n=10&ab_group=A` |
| GET | `/search?q=space&top_n=10&ab_group=B` |
| POST | `/events` |

Пример:

```bash
curl "http://localhost:8000/recommendations/278?top_n=5&ab_group=A"
```

Ответ:

```json
{
  "source": {"movie_id": 278, "title": "The Shawshank Redemption"},
  "ab_group": "A",
  "strategy": "content+cf",
  "recommendations": [
    {"movie_id": 13, "title": "Forrest Gump", "score": 0.71}
  ]
}
```

---

## 6. Запуск

```bash
cd kafka-movie-recommendation
docker compose up --build -d
```

- Kafka UI: `http://localhost:8081`
- API: `http://localhost:8000`
- Swagger: `http://localhost:8000/docs`

Логи:

```bash
docker compose logs -f recommender event-generator recommendation-api
```

### Результаты

- Индекс строится за **2.3–3.8 с**;
- 10 000 фильмов публикуются в Kafka за ~17 с;
- CF: **300 пользователей**, **9 000 взаимодействий**;
- TF-IDF: **15 000 признаков**;
- `engine_p95_ms` = **12–22 мс** (требование < 100 мс);
- end-to-end после прогрева — **~16 мс** на событие.

Пример поиска `space adventure`:

```json
[
  {"title": "Space Chimps", "score": 0.445},
  {"title": "Space Pirate Captain Harlock", "score": 0.4317},
  {"title": "The Space Between Us", "score": 0.4127},
  {"title": "Lost in Space", "score": 0.3595},
  {"title": "Zathura: A Space Adventure", "score": 0.3591}
]
```

---

## 7. Тесты

```bash
docker compose run --rm --no-deps recommender python -m unittest discover -s tests -v
```

Проверяются загрузка данных, рекомендации по фильму, поиск, A/B, обработка неизвестного ID.

---

## 8. Соответствие требованиям

| Требование | Реализация |
|---|---|
| Топики для событий | `user-events` |
| Сбор взаимодействий | event-generator + `POST /events` |
| Обработка в реальном времени | recommender consumer |
| Collaborative filtering | item-item CF на синтетических взаимодействиях |
| Контекст | `preferred_genre`, `device`, `hour` |
| < 100 мс | измеряется `engine_latency_ms` |
| A/B | группы A/B с разными весами |
| API | FastAPI |

---

## 9. Вывод

Построена end-to-end рекомендательная система на Kafka: каталог фильмов, поток пользовательских событий, гибридный рекомендатель (контент + CF + контекст + A/B), топик рекомендаций и REST API. Система запускается одной командой Docker Compose и готова к демонстрации.

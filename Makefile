.PHONY: up down logs build test api

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f recommender event-generator recommendation-api

build:
	docker compose build

test:
	docker compose run --rm --no-deps recommender python -m unittest discover -s tests -v

api:
	curl -s http://localhost:8000/health | python -m json.tool

.PHONY: format format-check typecheck test test-fastapi test-consumer check up up-mock down logs

format:
	black .
	isort .

format-check:
	black --check .
	isort --check-only .

typecheck:
	mypy fastapi_app/app
	mypy consumer/app

test: test-fastapi test-consumer

test-fastapi:
	cd fastapi_app && python -m pytest tests/ -v

test-consumer:
	cd consumer && python -m pytest tests/ -v

check: format-check typecheck test

up:
	docker compose up -d

up-mock:
	docker compose --profile mock up -d

down:
	docker compose down

logs:
	docker compose logs -f

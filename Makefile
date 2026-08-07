.PHONY: venv install test lint fix run run-ephemeral e2e clean

PY := ./.venv/bin/python

venv:
	uv venv --python 3.12 .venv

install: venv
	uv pip install --python .venv/bin/python -e ".[dev]"

# ZIDANE_ENV_FILE= keeps the suite hermetic: a developer's .env must never decide
# whether these tests talk to a real Mongo.
test:
	ZIDANE_ENV_FILE= $(PY) -m pytest tests -q --ignore=tests/integration

infra-up:
	docker compose up -d mongo redis
	@echo "waiting for health…"
	@for i in $$(seq 1 30); do \
		n=$$(docker compose ps --format '{{.Health}}' | grep -c healthy); \
		[ "$$n" -ge 2 ] && break; sleep 2; \
	done
	@docker compose ps --format '{{.Name}}\t{{.Health}}\t{{.Ports}}'

infra-down:
	docker compose down

# Real MongoDB + Redis. Skips itself if they are not up.
integration: infra-up
	$(PY) -m pytest tests/integration -q

lint:
	./.venv/bin/ruff check app tests

fix:
	./.venv/bin/ruff check app tests --fix

# Persists to MongoDB: settings come from .env, which is created from .env.example on
# first run. Anything exported in the shell still wins over the file.
run: .env
	ZIDANE_DEBUG=1 $(PY) -m uvicorn app.main:app --host 0.0.0.0 --port 17001 --reload

.env:
	@cp .env.example .env
	@echo "created .env from .env.example — edit it to point at your MongoDB"
	@echo "(run 'make infra-up' first if you have no Mongo on 127.0.0.1:17017)"

# In-memory, no Mongo needed: the old `make run` behaviour, for a throwaway server.
run-ephemeral:
	ZIDANE_DEBUG=1 ZIDANE_ENV_FILE= $(PY) -m uvicorn app.main:app \
		--host 0.0.0.0 --port 17001 --reload

# Full vertical-slice proof: real backend, two real agents, a real workflow.
e2e:
	ZIDANE_ENV_FILE= $(PY) scripts/e2e_demo.py

check: lint test e2e

check-all: lint test integration e2e

clean:
	rm -rf task_logs task_logs_test .pytest_cache **/__pycache__

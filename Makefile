.PHONY: venv install test lint fix run e2e clean

PY := ./.venv/bin/python

venv:
	uv venv --python 3.12 .venv

install: venv
	uv pip install --python .venv/bin/python -e ".[dev]"

test:
	$(PY) -m pytest tests -q --ignore=tests/integration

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

run:
	ZIDANE_DEBUG=1 $(PY) -m uvicorn app.main:app --host 0.0.0.0 --port 17001 --reload

# Full vertical-slice proof: real backend, two real agents, a real workflow.
e2e:
	$(PY) scripts/e2e_demo.py

check: lint test e2e

check-all: lint test integration e2e

clean:
	rm -rf task_logs task_logs_test .pytest_cache **/__pycache__

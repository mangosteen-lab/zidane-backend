SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

UV ?= uv
HOST ?= 0.0.0.0
PORT ?= 17001
ENV_FILE ?= .env
ENV_ARGS := $(if $(wildcard $(ENV_FILE)),--env-file $(ENV_FILE),)

.PHONY: help install install-prod start dev test format check clean

help:
	@echo "Zidane Server"
	@echo "  make install       Install locked development dependencies"
	@echo "  make install-prod  Install locked runtime dependencies"
	@echo "  make start         Start the server in the foreground"
	@echo "  make dev           Start with automatic reload"
	@echo "  make test          Run tests"
	@echo "  make format        Format Python sources"
	@echo "  make check         Run formatting, lint, and tests"
	@echo "  make clean         Remove generated local artifacts"

install:
	$(UV) sync --extra dev --locked

install-prod:
	$(UV) sync --locked

start:
	$(UV) run --locked uvicorn app.main:app --host $(HOST) --port $(PORT) $(ENV_ARGS)

dev:
	$(UV) run --locked uvicorn app.main:app --host $(HOST) --port $(PORT) --reload $(ENV_ARGS)

test:
	$(UV) run --locked pytest -q

format:
	$(UV) run --locked ruff format app tests

check:
	$(UV) run --locked ruff format --check app tests
	$(UV) run --locked ruff check app tests
	$(UV) run --locked pytest -q

clean:
	rm -rf .pytest_cache .ruff_cache .venv app/__pycache__ tests/__pycache__ *.egg-info

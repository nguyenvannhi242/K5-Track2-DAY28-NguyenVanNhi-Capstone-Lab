SHELL := /bin/bash
PROJECT := vin-day28
PYTHON ?= python3
COMPOSE := docker compose -p $(PROJECT)

.PHONY: init-env models up stop status test verify scan-secrets down-clean

init-env:
	@$(PYTHON) scripts/init_env.py

models:
	@$(PYTHON) scripts/download_models.py

up:
	@$(PYTHON) scripts/init_env.py --require-llm
	@$(PYTHON) scripts/download_models.py
	@$(COMPOSE) up -d --build
	@$(PYTHON) scripts/wait_ready.py

stop:
	@$(COMPOSE) stop

status:
	@$(COMPOSE) ps

test:
	@$(PYTHON) tests/run_acceptance.py

verify:
	@$(PYTHON) scripts/verify_cp.py $(CP)

scan-secrets:
	@$(PYTHON) scripts/scan_secrets.py

down-clean:
	@$(COMPOSE) down -v --remove-orphans

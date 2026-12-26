PYTHON ?= python3
VENV ?= .venv
PIP := $(VENV)/bin/pip
PY := $(VENV)/bin/python
PYTEST := $(VENV)/bin/pytest
RUFF := $(VENV)/bin/ruff
DBT := $(VENV)/bin/dbt

.PHONY: setup run run-duckdb stream-demo dbt-docs test lint clean

setup:
	$(PYTHON) -m venv $(VENV)
	$(PIP) install --upgrade pip
	$(PIP) install -r requirements-dev.txt

run:
	PYTHONPATH=. $(PY) -m scripts.run_pipeline --engine pyspark --customers 1200 --days 90

run-duckdb:
	PYTHONPATH=. $(PY) -m scripts.run_pipeline --engine duckdb --customers 1200 --days 90

stream-demo:
	PYTHONPATH=. $(PY) -m src.streaming.event_producer --count 250
	PYTHONPATH=. $(PY) -m src.streaming.event_consumer

dbt-docs:
	cd dbt_project && WAREHOUSE_PATH=$(CURDIR)/data/warehouse/churn_lakehouse.duckdb SILVER_DIR=$(CURDIR)/data/silver $(CURDIR)/$(DBT) docs generate --profiles-dir . --project-dir .

test:
	PYTHONPATH=. $(PYTEST)

lint:
	$(RUFF) check src scripts tests orchestration

clean:
	rm -rf data/raw data/bronze data/silver data/dlq data/warehouse data/stream_spool reports/*.html dbt_project/target dbt_project/logs

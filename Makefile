.PHONY: up down init seed-rules run-generator run-pipeline run-decision run-lms demo test

PYTHON = python
VENV_INFRA = infra/.venv
VENV_GEN = event-generator/.venv
VENV_PIPELINE = feature-pipeline/.venv
VENV_DECISION = decision-service/.venv
VENV_LMS = lms-mock/.venv

up:
	docker compose up -d
	@echo "Waiting for services to be healthy..."
	@docker compose ps

down:
	docker compose down -v

init: _venv-infra
	$(VENV_INFRA)/bin/python infra/create_buckets.py
	$(VENV_INFRA)/bin/python infra/create_topics.py
	$(VENV_INFRA)/bin/python infra/upload_segment_ref.py
	@echo "Running feast apply..."
	cd feast_repo && ../.venv-feast/bin/feast apply

seed-rules: _venv-infra
	$(VENV_INFRA)/bin/python rules/seed_rules.py

run-generator: _venv-generator
	$(VENV_GEN)/bin/python event-generator/run.py --tps 50

run-pipeline:
	feature-pipeline/spark_submit.sh

run-decision: _venv-decision
	$(VENV_DECISION)/bin/uvicorn decision_service.app:app --app-dir decision-service --host 0.0.0.0 --port 8001 --reload

run-lms: _venv-lms
	$(VENV_LMS)/bin/uvicorn lms_mock.app:app --app-dir lms-mock --host 0.0.0.0 --port 8002 --reload

demo:
	@$(MAKE) run-pipeline &
	@$(MAKE) run-decision &
	@$(MAKE) run-lms &
	@sleep 5
	@$(MAKE) run-generator

test:
	@for svc in infra event-generator decision-service lms-mock rules feature-pipeline; do \
		echo "=== Testing $$svc ==="; \
		cd $$svc && ../$$(ls -d $$svc/.venv 2>/dev/null || echo ".venv")/bin/pytest tests/ --cov=. --cov-report=term-missing --cov-fail-under=95 || exit 1; \
		cd ..; \
	done

_venv-infra:
	@if [ ! -d "$(VENV_INFRA)" ]; then \
		$(PYTHON) -m venv $(VENV_INFRA) && \
		$(VENV_INFRA)/bin/pip install -r infra/requirements.txt; \
	fi

_venv-generator:
	@if [ ! -d "$(VENV_GEN)" ]; then \
		$(PYTHON) -m venv $(VENV_GEN) && \
		$(VENV_GEN)/bin/pip install -r event-generator/requirements.txt; \
	fi

_venv-decision:
	@if [ ! -d "$(VENV_DECISION)" ]; then \
		$(PYTHON) -m venv $(VENV_DECISION) && \
		$(VENV_DECISION)/bin/pip install -r decision-service/requirements.txt; \
	fi

_venv-lms:
	@if [ ! -d "$(VENV_LMS)" ]; then \
		$(PYTHON) -m venv $(VENV_LMS) && \
		$(VENV_LMS)/bin/pip install -r lms-mock/requirements.txt; \
	fi

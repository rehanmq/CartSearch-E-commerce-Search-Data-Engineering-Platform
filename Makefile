DC = docker compose
RUN = $(DC) run --rm --no-deps bootstrap
PYTHON ?= python3

.PHONY: up build schedule simulate refresh evaluate benchmark test integration check down logs
build:
	$(DC) build bootstrap
up: build
	$(DC) up --no-build -d --wait --wait-timeout 1800
schedule:
	$(DC) --profile schedule up -d --no-deps --wait prefect
	$(DC) --profile schedule up -d --no-deps scheduler
simulate:
	$(RUN) python -m cartsearch.stream simulate
refresh:
	$(RUN) python -m cartsearch.pipeline
evaluate:
	$(RUN) python -m cartsearch.evaluate --url http://api:8000
benchmark:
	$(PYTHON) -m cartsearch.evaluate
test:
	$(PYTHON) -m unittest discover -s tests -p 'test_core.py' -v
check: build
	$(RUN) python -m pytest -q -m "not integration"
integration:
	$(RUN) python -m pytest -q -m integration
logs:
	$(DC) logs -f --tail=80
down:
	$(DC) --profile schedule down

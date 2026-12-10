UV ?= uv
DATABRICKS ?= databricks
DOCKER_COMPOSE ?= docker compose
WORKSPACE_HOST ?=
DBT_ENV_FILE ?= dbt/.env
COMPOSE_FILE := airflow/docker-compose.yaml

.PHONY: config-templates setup auth test bundle-validate deploy validate dbt-debug dbt-build build airflow-build airflow-init airflow-up airflow-start airflow-stop

config-templates:
	@test -f .env.local || cp .env.example .env.local
	@test -f dbt/.env || cp dbt/example.env dbt/.env

setup: config-templates
	$(UV) sync

auth:
	@test -n "$(WORKSPACE_HOST)" || { echo "Usage: make auth WORKSPACE_HOST=https://your-workspace.cloud.databricks.com"; exit 2; }
	$(DATABRICKS) auth login --host "$(WORKSPACE_HOST)"

test:
	$(UV) run python -m unittest discover tests

bundle-validate:
	$(DATABRICKS) bundle validate

deploy: bundle-validate
	$(DATABRICKS) bundle deploy

validate: bundle-validate dbt-debug

dbt-debug:
	@test -f "$(DBT_ENV_FILE)" || { echo "Missing $(DBT_ENV_FILE); run 'make config-templates' and configure it first."; exit 2; }
	@set -a; . "$(DBT_ENV_FILE)"; set +a; cd dbt && $(UV) run dbt debug

dbt-build:
	@test -f "$(DBT_ENV_FILE)" || { echo "Missing $(DBT_ENV_FILE); run 'make config-templates' and configure it first."; exit 2; }
	@set -a; . "$(DBT_ENV_FILE)"; set +a; cd dbt && $(UV) run dbt build --select source:bronze+

build: dbt-build

airflow-build:
	$(DOCKER_COMPOSE) -f $(COMPOSE_FILE) build

airflow-init:
	$(DOCKER_COMPOSE) -f $(COMPOSE_FILE) up airflow-init

airflow-up:
	$(DOCKER_COMPOSE) -f $(COMPOSE_FILE) up -d

airflow-start: airflow-build airflow-init airflow-up

airflow-stop:
	$(DOCKER_COMPOSE) -f $(COMPOSE_FILE) down

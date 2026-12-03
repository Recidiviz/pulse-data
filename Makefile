.PHONY: help sync pylint docker-build docker-build-dev docker-build-base \
        cloudsql docker-admin docker-identity

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

uv-sync: ## Sync Python dependencies
	uv sync --all-extras

uv-shell: ## Instructions for how to enter a uv-shell
	@echo "The \`make\` tool cannot activate a virtual environment directly, because \`make\` runs commands in a subprocess that cannot modify your shell."
	@echo ""
	@echo "Run this command directly to activate your shell:"
	@echo "  source .venv/bin/activate"
	@echo ""
	@echo "To create a shortcut for activating the uv shell, add this to your ~/.zshrc:"
	@echo "  alias pulse-data-uv-shell='cd $(PWD) && source .venv/bin/activate'"

pylint: ## Run pylint
	./recidiviz/tools/lint/run_pylint.sh

# Reads the StepSecurity PyPI registry credential from Secret Manager into env vars
# for one command, and passes them to docker build as the BuildKit secrets that the
# Dockerfiles' uv sync steps mount. The values never appear on the command line.
DOCKER_REGISTRY_SECRET_ENV = \
	UV_INDEX_USERNAME="$$(gcloud secrets versions access latest --project=recidiviz-staging --secret=stepsecurity_registry_username)" \
	UV_INDEX_PASSWORD="$$(gcloud secrets versions access latest --project=recidiviz-staging --secret=stepsecurity_registry_password)"
DOCKER_REGISTRY_SECRET_ARGS = --secret id=uv_index_username,env=UV_INDEX_USERNAME --secret id=uv_index_password,env=UV_INDEX_PASSWORD

docker-build: ## Build app Docker image
	$(DOCKER_REGISTRY_SECRET_ENV) docker build . $(DOCKER_REGISTRY_SECRET_ARGS) -f Dockerfile --target recidiviz-app -t us-docker.pkg.dev/recidiviz-staging/appengine/default:latest --platform=linux/amd64

docker-build-dev: ## Build dev Docker image
	$(DOCKER_REGISTRY_SECRET_ENV) docker build . $(DOCKER_REGISTRY_SECRET_ARGS) -f Dockerfile --target recidiviz-dev -t us-docker.pkg.dev/recidiviz-staging/appengine/default:latest --platform=linux/amd64

docker-build-base: ## Build base Docker image
	$(DOCKER_REGISTRY_SECRET_ENV) docker build . $(DOCKER_REGISTRY_SECRET_ARGS) -f Dockerfile.recidiviz-base -t us-docker.pkg.dev/recidiviz-staging/recidiviz-base/default:latest --platform=linux/amd64

cloudsql: ## Access Cloud SQL instance
	./recidiviz/tools/postgres/access_cloudsql_instance.sh

docker-admin: ## Run admin panel locally
	docker compose -f docker-compose.yaml -f docker-compose.admin-panel.yaml up

docker-case-triage: ## Run admin panel locally
	docker-compose -f docker-compose.yaml -f docker-compose.case-triage.yaml up

docker-identity: ## Run identity service locally
	docker compose -f docker-compose.yaml -f docker-compose.identity.yaml up
